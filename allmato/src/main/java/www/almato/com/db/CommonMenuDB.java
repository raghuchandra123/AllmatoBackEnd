package www.almato.com.db;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import com.allmato.common.table.Item;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbIndex;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryEnhancedRequest;

import java.util.List;

@Component
public class CommonMenuDB {

    @Value("${db.menu-table}")
    private String menuTable;

    @Autowired
    DynamoDbIndex<Item> combinedMenuIndex;

    public List<Item> getItemsByRank(int startRank) {
        int endRank = startRank + 99;

        QueryConditional condition = QueryConditional.sortBetween(
                Key.builder()
                        .partitionValue("AVAILABLE")
                        .sortValue(startRank)
                        .build(),
                Key.builder()
                        .partitionValue("AVAILABLE")
                        .sortValue(endRank)
                        .build()
        );

        QueryEnhancedRequest request = QueryEnhancedRequest.builder()
                .queryConditional(condition)
                .attributesToProject(
                        "item",
                        "item_id",
                        "price"
                )
                .scanIndexForward(true)
                .build();

        return combinedMenuIndex.query(request).iterator().next().items();
    }
}
