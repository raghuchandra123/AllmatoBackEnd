package www.allmato.orderconsumer.consumer;

import com.allmato.common.pojo.PriceAndQuantity;
import com.allmato.common.table.ItemAvailability;
import com.allmato.common.table.Order;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.enhanced.dynamodb.model.Page;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import com.allmato.common.table.RestaurantBusiness;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import www.allmato.orderconsumer.db.RestaurantBusinessDB;
import www.allmato.orderconsumer.pojo.RestaurantOrderEarning;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Component
public class OrderConsumer {

    @Autowired
    private RestaurantBusinessDB restaurantBusinessDB;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private DynamoDbAsyncClient dynamoDbAsyncClient;

    @Autowired
    private DynamoDbClient dynamoDbClient;

    @KafkaListener(topics="order", groupId = "order-consumer")
    public void consumer(Order requestedOrder, Acknowledgment acknowledgment) {
        /*
            We don't want to over engineer "Assigning order". The table restaurants_business_<Date> will have restaurant name, item Id, earnings(today earnings),
            rating, sort formula value(sort key), available. Item Id is partition key , restaurant name + Item Id is primary key.

            We are dealing with small orders where total order items < 20.

            If restaurant says an item is available, then we assume it will not delay the order, if it delays and claims available for an item then the restaurant
            rating will be penalised.

            for now, we do not save the previous orders or any sort of data, as we do not have real users. The main focus will be on saving the data that is only
            required for order assignment. Ideally we do not want to deviate from our goal.

            TODO: make a Partition key on available column in items table.

            TODO: In restaurant table add a column menu

             [
                {
                  "item": "dessert",
                  "available": true
                },
                {
                  "item": "Vada",
                  "available": false
                }
             ]

             1. every item has 0.1(10% of restaurants) probability of finding it.
             2. In the first 30 restaurants it self i should be able to find a match for all items in the order.
             3. Zomato peek orders per sec is 140 requests/sec.
             4. So the consumer takes < 10 ms for an order to process, there are 3 consumers so 3 orders processed per 10 ms per sec 300 orders
             can be processed which is twice the peak time time orders that any food ordering app gets per region.

        */

        // create tables
        // fetch first 100 items from 'RestaurantsBusiness'
        Boolean queryingDBFirstTime = true;
        Map<String, AttributeValue> lastEvaluatedKey = null;

        Map<String, PriceAndQuantity> itemIdToQuantityMapOrder = new HashMap<>(requestedOrder.getItemQuantityMap());
        Map<String, String> itemIdToRestaurantIdMap = new HashMap<>();
        Map<String, RestaurantBusiness> lockedRestaurants = new HashMap<>();

        while (itemIdToQuantityMapOrder.size() > 0) {

            Page<RestaurantBusiness> itemsInPage;
            if (queryingDBFirstTime) {
                itemsInPage = restaurantBusinessDB.getFirstPage();
                queryingDBFirstTime = false;
            } else if (lastEvaluatedKey != null) {
                itemsInPage = restaurantBusinessDB.getNextPage(lastEvaluatedKey);
            } else {
                break;
            }

            List<RestaurantBusiness> restaurants = itemsInPage.items();
            lastEvaluatedKey = itemsInPage.lastEvaluatedKey();

            for (RestaurantBusiness restaurantBusiness : restaurants) {
                List<ItemAvailability> menu = restaurantBusiness.getMenu();
                Set<String> availableItems = new HashSet<>();

                for (ItemAvailability item : menu) {
                    if ((item.getAvailable()) && (item.getItemId() != null && itemIdToQuantityMapOrder.containsKey(item.getItemId()))) {
                        if ((redisTemplate.hasKey(restaurantBusiness.getRestaurantId()) && redisTemplate.opsForValue().get(restaurantBusiness.getRestaurantId()).equals(requestedOrder.getOrderId()))) {
                            itemIdToRestaurantIdMap.put(item.getItemId(), restaurantBusiness.getRestaurantId());
                            itemIdToQuantityMapOrder.remove(item.getItemId());
                        }
                        if (!redisTemplate.hasKey(restaurantBusiness.getRestaurantId())) {
                            Boolean isReserved = redisTemplate.opsForValue().setIfAbsent(restaurantBusiness.getRestaurantId(), requestedOrder.getOrderId(), 1, TimeUnit.MINUTES);
                            if (isReserved) {
                                itemIdToRestaurantIdMap.put(item.getItemId(), restaurantBusiness.getRestaurantId());
                                lockedRestaurants.put(restaurantBusiness.getRestaurantId(), restaurantBusiness);
                                itemIdToQuantityMapOrder.remove(item.getItemId());
                            }
                        }
                    }
                }

                if (itemIdToQuantityMapOrder.size() == 0) {
                    break;
                }
            }
        }

        if (itemIdToQuantityMapOrder.size() > 0)  {
            throw new RuntimeException("Unable to allot restaurant at this time, Please try again");
        }
        else {
            // update business of restaurant, RestaurantsBusiness
            Map<String, RestaurantOrderEarning> restaurantIdToItemsAndEarningMap = calculateRestaurantOrderEarning(requestedOrder, itemIdToRestaurantIdMap);
            Double totalOrderIncome = 0.0;
            for (Map.Entry<String, RestaurantOrderEarning> entry : restaurantIdToItemsAndEarningMap.entrySet()) {
                totalOrderIncome += entry.getValue().getTotalIncome();
            }

            Map<String, Double> businessMadeByRestaurant = calculateBusinessMadeToday(restaurantIdToItemsAndEarningMap);
            // update RestaurantsBusiness in async
            updateRestaurantsBusinessInAsync(businessMadeByRestaurant, lockedRestaurants);
            // release the restaurants from cache
            for (Map.Entry<String, RestaurantBusiness> entry : lockedRestaurants.entrySet()) {
                String restaurantId = entry.getKey();
                redisTemplate.delete(restaurantId);
            }
            // save in Order DB,
            saveOrderRestaurantAllocation(requestedOrder.getOrderId(), totalOrderIncome, restaurantIdToItemsAndEarningMap);
            acknowledgment.acknowledge();
        }
    }

    private void saveOrderRestaurantAllocation(String orderId, Double totalOrderIncome, Map<String, RestaurantOrderEarning> restaurantIdToItemsAndEarningMap) {
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("orderId", AttributeValue.fromS(orderId));
        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":totalOrderValue", AttributeValue.fromN(BigDecimal.valueOf(totalOrderIncome).toPlainString()));
        values.put(":status", AttributeValue.fromS("Order Assigned"));

        List<AttributeValue> list = new ArrayList<>();
        for (Map.Entry<String, RestaurantOrderEarning> entry: restaurantIdToItemsAndEarningMap.entrySet()) {
            Map<String, AttributeValue> val = new HashMap<>();
            val.put("restaurantId", AttributeValue.fromS(entry.getKey()));
            val.put("totalOrderIncomeForRestaurant", AttributeValue.fromS(BigDecimal.valueOf(entry.getValue().getTotalIncome()).toPlainString()));
            List<AttributeValue> itemIdsList = entry.getValue().getItemIds().stream().map(itemId -> {
                return AttributeValue.fromS(itemId);
            }).collect(Collectors.toList());
            val.put("itemIds", AttributeValue.fromL(itemIdsList));

            list.add(AttributeValue.fromM(val));
        }
        values.put(":itemsAllocationToRestaurants", AttributeValue.fromL(list));

        UpdateItemRequest request = UpdateItemRequest.builder()
                .tableName("Orders")
                .key(key)
                .updateExpression("SET totalOrderValue = :totalOrderValue, itemsAllocationToRestaurants = :itemsAllocationToRestaurants, #status = :status")
                .conditionExpression("attribute_exists(orderId)")
                .expressionAttributeNames(Map.of(
                        "#status", "status"
                ))
                .expressionAttributeValues(values)
                .build();

        UpdateItemResponse updateItemResponse = dynamoDbClient.updateItem(request);
    }

    private Map<String, Double> calculateBusinessMadeToday(Map<String, RestaurantOrderEarning> restaurantIdToItemsAndEarningMap) {
        Map<String, Double> businessMadeToday = new HashMap<>();

        for (Map.Entry<String, RestaurantOrderEarning> entry : restaurantIdToItemsAndEarningMap.entrySet()) {
            businessMadeToday.put(entry.getKey(), entry.getValue().getTotalIncome());
        }

        return businessMadeToday;
    }

    private Map<String, RestaurantOrderEarning> calculateRestaurantOrderEarning(Order requestedOrder, Map<String, String> itemIdToRestaurantIdMap) {
        Map<String, PriceAndQuantity> itemIdToQuantityMap = requestedOrder.getItemQuantityMap();
        Map<String, RestaurantOrderEarning> restaurantIdToItemsEarningMap = new HashMap<>();

        for (Map.Entry<String, PriceAndQuantity> entry : itemIdToQuantityMap.entrySet()) {
            String itemId = entry.getKey();
            String restaurantId = itemIdToRestaurantIdMap.get(itemId);

            Integer price = entry.getValue().getItemPrice();
            Integer quantity = entry.getValue().getQuantity();

            RestaurantOrderEarning restaurantOrderEarning;

            if (restaurantIdToItemsEarningMap.containsKey(restaurantId)) {
                restaurantOrderEarning = restaurantIdToItemsEarningMap.get(restaurantId);
            }
            else {
                restaurantOrderEarning = new RestaurantOrderEarning(new ArrayList<>(), 0.0);
                restaurantIdToItemsEarningMap.put(restaurantId, restaurantOrderEarning);
            }

            List<String> itemIds = restaurantOrderEarning.getItemIds();
            Double totalEarning = restaurantOrderEarning.getTotalIncome();

            totalEarning += price*quantity;
            itemIds.add(itemId);
            restaurantOrderEarning.setTotalIncome(totalEarning);
        }

        return restaurantIdToItemsEarningMap;
    }

    public CompletableFuture<Void> updateRestaurantsBusinessInAsync(
            Map<String, Double> businessMadeByRestaurants, Map<String, RestaurantBusiness> lockedRestaurants) {

        int concurrency = 25;
        ReentrantLock lock = new ReentrantLock(true);

        CompletableFuture<?>[] workers = IntStream.range(0, concurrency)
                .mapToObj(i -> processNext(businessMadeByRestaurants, lockedRestaurants, lock))
                .toArray(CompletableFuture[]::new);

        return CompletableFuture.allOf(workers);
    }

    private CompletableFuture<Void> processNext(
            Map<String, Double> businessMadeByRestaurants, Map<String, RestaurantBusiness> lockedRestaurants, ReentrantLock lock) {

        Map.Entry<String, Double> entry = getOneEntry(businessMadeByRestaurants, lock);

        if (entry == null) {
            return CompletableFuture.completedFuture(null);
        }

        String restaurantId = entry.getKey();
        Double todaysIncome = entry.getValue() + lockedRestaurants.get(restaurantId).getTodaysIncome();
        Double weightedIncome = todaysIncome + (todaysIncome*(lockedRestaurants.get(restaurantId).getRating()));



        return updateASingleRestaurantBusiness(restaurantId, weightedIncome, todaysIncome)
                .thenCompose(ignored ->
                        processNext(businessMadeByRestaurants, lockedRestaurants, lock));
    }

    private Map.Entry<String, Double> getOneEntry(Map<String, Double> businessMadeByRestaurants, ReentrantLock lock) {
        lock.lock();
        try {
            if (businessMadeByRestaurants.size() == 0) {
                return null;
            }
            Map.Entry<String, Double> entry = businessMadeByRestaurants.entrySet().iterator().next();
            businessMadeByRestaurants.remove(entry.getKey());
            return entry;
        } finally {
            lock.unlock();
        }
    }

    private CompletableFuture<UpdateItemResponse> updateASingleRestaurantBusiness(String restaurantId , Double weightedIncome, Double todaysIncome) {
        Map<String, AttributeValue> key = new HashMap<>();
        Map<String, AttributeValue> value = new HashMap<>();

        key.put("restaurantId", AttributeValue.fromS(restaurantId));
        value.put(":weighted", AttributeValue.fromN(BigDecimal.valueOf(weightedIncome).toPlainString()));
        value.put(":todays", AttributeValue.fromN(BigDecimal.valueOf(todaysIncome).toPlainString()));

        UpdateItemRequest request = UpdateItemRequest.builder()
                .tableName("RestaurantsBusiness")
                .key(key)
                .updateExpression("SET weighted_income = :weighted, todays_income = :todays")
                .conditionExpression("attribute_exists(restaurantId)")
                .expressionAttributeValues(value)
                .build();
        return dynamoDbAsyncClient.updateItem(request);
    }

}
