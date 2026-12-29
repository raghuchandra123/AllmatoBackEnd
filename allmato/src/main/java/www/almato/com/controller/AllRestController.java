package www.almato.com.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import www.almato.com.component.OrderProducer;
import www.almato.com.pojo.Item;
import www.almato.com.pojo.Menu;
import www.almato.com.pojo.OrderResponse;
import www.almato.com.service.AllmatoService;
import com.allmato.common.table.Order;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;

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
    AllmatoService allmatoService;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    OrderProducer producer;

    private static final String menuTableGSI = "GSI";

    @GetMapping("/allmato/v1/items")
    public Menu getAllItems(@RequestParam(required = false) String lstKeEncrpt) throws Exception {

        /*
            We are not considering refreshing prices as they change. which will be taken up later.
         */

        Map<String, String> replaceColumn = new HashMap<>();
        replaceColumn.put("#item", "item");
        Map<String, AttributeValue> replaceValue = new HashMap<>();
        replaceValue.put(":status", AttributeValue.builder().s("AVAILABLE").build());

        QueryRequest.Builder queryBuilder = QueryRequest.builder()
                .tableName(menuTable)
                .indexName(menuTableGSI)
                .keyConditionExpression("availability_status = :status")
                .expressionAttributeNames(replaceColumn)
                .expressionAttributeValues(replaceValue)
                .projectionExpression("item_id, #item, price")
                .limit(10);

        if (lstKeEncrpt != null && !lstKeEncrpt.isEmpty()) {
            byte[] decode = Base64.getUrlDecoder().decode(lstKeEncrpt);
            String jsonStringLstKey = new String(decode, StandardCharsets.UTF_8);

            JsonNode root = mapper.readTree(jsonStringLstKey);

            Map<String, AttributeValue> lastKey = new HashMap<>();

            root.properties().forEach(entry -> {
                JsonNode value = entry.getValue();

                if (value.has("S")) {
                    lastKey.put(entry.getKey(),
                            AttributeValue.fromS(value.get("S").asText()));
                } else if (value.has("N")) {
                    lastKey.put(entry.getKey(),
                            AttributeValue.fromN(value.get("N").asText()));
                }
            });
            queryBuilder.exclusiveStartKey(lastKey);
        }

        QueryRequest request = queryBuilder.build();
        QueryResponse response;
        try {
            response = dynamoDbClient.query(request);
        } catch (Exception ex) {
            System.out.println("Some thing went wrong when calling dynamo db");
            throw new Exception(ex);
        }

        List<Map<String, AttributeValue>> rows = response.items();
        Map<String, AttributeValue> lastEvaluatedKey = response.lastEvaluatedKey();
        Map<String, Object> betterConvert = new HashMap<>();

        for (Map.Entry<String, AttributeValue> entry : lastEvaluatedKey.entrySet()) {
            if (entry.getValue().s() != null) {
                betterConvert.put(entry.getKey(), Map.of("S", entry.getValue().s()));
            }
            else {
                betterConvert.put(entry.getKey(), Map.of("N", entry.getValue().n()));
            }
        }

        String jsonStringLstKey = mapper.writeValueAsString(betterConvert);

        Menu menu = new Menu();
        menu.setLstKeEncrpt(Base64.getUrlEncoder().encodeToString(jsonStringLstKey.getBytes(StandardCharsets.UTF_8)));

        if (lastEvaluatedKey.size() > 0) {
            menu.setCanQueryForMore(true);
        }
        else {
            menu.setCanQueryForMore(false);
        }

        for (Map<String, AttributeValue> element : rows) {
            System.out.println(element);
            Item item = new Item();
            for (Map.Entry<String, AttributeValue> entry: element.entrySet()) {
                if (entry.getKey().toLowerCase().equals("item")) {
                    item.setItem(entry.getValue().s());
                }
                else if (entry.getKey().toLowerCase().equals("item_id")) {
                    item.setItemId(entry.getValue().s());
                }
                else {
                    item.setPrice(Integer.parseInt(entry.getValue().n()));
                }
            }
            menu.addItem(item);
        }
        System.out.println("------------------Done------------------------");
        return menu;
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
                BatchGetItemRequest itemRequest = allmatoService.processItemIdsAsync(subList);
                futuristicIds.add(dynamoDbAsyncClient.batchGetItem(itemRequest));
            }
            Map<String, Integer> itemIdToPrinceMap = new HashMap<>();
            for (CompletableFuture<BatchGetItemResponse> batchOFReq : futuristicIds) {
                BatchGetItemResponse response = batchOFReq.join();
                allmatoService.save(response, itemIdToPrinceMap);

                while (response.unprocessedKeys().size() > 0) {
                    BatchGetItemRequest request = BatchGetItemRequest
                            .builder()
                            .requestItems(response.unprocessedKeys())
                            .build();
                    response = dynamoDbAsyncClient.batchGetItem(request).join();
                    allmatoService.save(response, itemIdToPrinceMap);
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
