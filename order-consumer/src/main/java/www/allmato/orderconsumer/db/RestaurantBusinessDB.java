package www.allmato.orderconsumer.db;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbIndex;
import software.amazon.awssdk.enhanced.dynamodb.model.Page;
import com.allmato.common.table.RestaurantBusiness;
import software.amazon.awssdk.enhanced.dynamodb.model.PageIterable;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryEnhancedRequest;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.util.List;
import java.util.Map;


@Component
public class RestaurantBusinessDB {

    @Autowired
    private DynamoDbIndex<RestaurantBusiness> restaurantBusinessGSIIndex;

    private static final List<String> columnsToRetrieve = List.of("restaurantId", "rating", "todays_income", "menu");
    private static final QueryConditional condition = QueryConditional.keyEqualTo(
            Key.builder()
                    .partitionValue("OPEN")
                    .build()
    );

    public Page<RestaurantBusiness> getFirstPage() {

        PageIterable<RestaurantBusiness> pages = (PageIterable<RestaurantBusiness>) restaurantBusinessGSIIndex.query(
                QueryEnhancedRequest.builder()
                        .queryConditional(condition)
                        .scanIndexForward(true)
                        .limit(100)
                        .attributesToProject(columnsToRetrieve)
                        .build()
        );

        return pages.iterator().next();
    }

    public Page<RestaurantBusiness> getNextPage(Map<String, AttributeValue> lastEvaluatedKey) {

        PageIterable<RestaurantBusiness> pages = (PageIterable<RestaurantBusiness>) restaurantBusinessGSIIndex.query(
                QueryEnhancedRequest.builder()
                        .queryConditional(condition)
                        .scanIndexForward(true)
                        .limit(100)
                        .exclusiveStartKey(lastEvaluatedKey)
                        .attributesToProject(columnsToRetrieve)
                        .build()
        );

        return pages.iterator().next();
    }
}
