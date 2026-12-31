package www.almato.com.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import tools.jackson.databind.ObjectMapper;
import www.almato.com.component.OrderProducer;
import www.almato.com.helper.RedisInjectHelper;
import com.allmato.common.table.Item;
import www.almato.com.pojo.Menu;
import www.almato.com.pojo.OrderResponse;
import www.almato.com.helper.AllmatoHelper;
import com.allmato.common.table.Order;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static www.almato.com.constants.AllmatoConstants.REDIS_MENU_CHUNK_PREFIX;

@RestController
public class AllRestController {

    @Value("${db.menu-table}")
    private String menuTable;

    @Autowired
    private DynamoDbClient dynamoDbClient;

    @Autowired
    private DynamoDbEnhancedClient dynamoDbEnhancedClient;

    @Autowired
    DynamoDbAsyncClient dynamoDbAsyncClient;

    @Autowired
    DynamoDbTable<Order> orderTable;

    @Autowired
    RedisTemplate<String, Object> redisTemplate;

    @Autowired
    RedisInjectHelper redisInjectHelper;

    @Autowired
    AllmatoHelper allmatoHelper;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    OrderProducer producer;

    private static final String menuTableGSI = "GSI";

    @GetMapping("/allmato/v1/items")
    public Menu getAllItems(@RequestParam(required = false) String lstKeEncrpt) {
        try {
            int key = 0;
            Integer requestedPiece = 0;
            int partition = 0;

            if (lstKeEncrpt != null && !lstKeEncrpt.isEmpty()) {
                byte[] bytes = Base64.getUrlDecoder().decode(lstKeEncrpt);
                requestedPiece = Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
                key = requestedPiece/10;
                partition = requestedPiece%10;
            }

            // Use it for query range in dynamoDB if redis miss
            int startRank = key*100;

            // get List of items from redis
            List<Item> listOfItem = (List<Item>)redisTemplate.opsForValue().get(REDIS_MENU_CHUNK_PREFIX+key);

            if (listOfItem == null) {
                listOfItem = redisInjectHelper.injectAndReturn(startRank);
            }

            Menu menu = new Menu();
            if (listOfItem.isEmpty() || listOfItem.size() <= (partition*10)) {
                menu.setCanQueryForMore(false);
                return menu;
            }
            else {
                menu.setMenu(listOfItem.subList(partition*10, Math.min(listOfItem.size(), (partition+1)*10)));
                partition++;
                requestedPiece++;
                if (partition != 10 && ((partition*10) >= listOfItem.size())) {
                    menu.setCanQueryForMore(false);
                }
                else {
                    menu.setCanQueryForMore(true);
                    menu.setLstKeEncrpt(Base64.getEncoder().encodeToString(requestedPiece.toString().getBytes(StandardCharsets.UTF_8)));
                }
                return menu;
            }
        } catch (Exception ex) {
            Menu menu = new Menu();
            menu.setCanQueryForMore(true);
            menu.setSuccess(false);
            menu.setErrorMessage(ex.toString());
            return menu;
        }
    }

    @PostMapping("allmato/v1/order")
    public OrderResponse placeOrderRequest(@RequestBody Map<String, Integer> order) {
        /*
            Ideally Order item should be created before this api gets triggered. And payment needs to be done.
            Because we dont have payment flow we are creating order item in this api it self.
         */

        try {

            for (Map.Entry<String, Integer> entry : order.entrySet()) {
                if (entry.getValue() == 0) {
                    order.remove(entry.getKey());
                }
                else if (entry.getValue() < 0) {
                    return new OrderResponse(false, "invalid order");
                }
            }

            if (order.size() == 0) {
                return new OrderResponse(false, "Empty order");
            }

            List<String> itemIds = new ArrayList<>(order.keySet()), subList;
            List<CompletableFuture<BatchGetItemResponse>> futuristicIds = new ArrayList<>();
            for (int i = 0; i < itemIds.size(); i = i + 100) {
                subList = itemIds.subList(i, Math.min(i + 100, itemIds.size()));
                BatchGetItemRequest itemRequest = allmatoHelper.processItemIdsAsync(subList);
                futuristicIds.add(dynamoDbAsyncClient.batchGetItem(itemRequest));
            }
            Map<String, Integer> itemIdToPrinceMap = new HashMap<>();
            for (CompletableFuture<BatchGetItemResponse> batchOFReq : futuristicIds) {
                BatchGetItemResponse response = batchOFReq.join();
                allmatoHelper.save(response, itemIdToPrinceMap);

                while (response.unprocessedKeys().size() > 0) {
                    BatchGetItemRequest request = BatchGetItemRequest
                            .builder()
                            .requestItems(response.unprocessedKeys())
                            .build();
                    response = dynamoDbAsyncClient.batchGetItem(request).join();
                    allmatoHelper.save(response, itemIdToPrinceMap);
                }
            }

            if (itemIdToPrinceMap.size() != order.size()) {
                return new OrderResponse(false, "Un-identified itemId");
            }

            Order orderObj = new Order();
            orderObj.setItemQuantityMap(order, itemIdToPrinceMap);
            orderTable.putItem(orderObj);

            SendResult<String, Order> result = producer.send(orderObj).join();
            return new OrderResponse(true, orderObj.getOrderId(), "Message placed");
        } catch (Exception ex) {
            System.out.println(ex);
            return new OrderResponse(false, "Unexpected failure, Please retry after some time");
        }
    }

}
