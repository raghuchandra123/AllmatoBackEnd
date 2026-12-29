package www.almato.com.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;

import java.util.*;

@Component
public class AllmatoService {

    @Value("${db.menu-table}")
    private String menuTable;

    public BatchGetItemRequest processItemIdsAsync(List<String> subList) {
        List<Map<String, AttributeValue>> rows = new ArrayList<>();
        for (String id : subList) {
            Map<String, AttributeValue> row = new HashMap<>();
            row.put("item_id", AttributeValue.fromS(id));
            rows.add(row);
        }

        KeysAndAttributes requestColumWithIds = KeysAndAttributes.builder()
                                                         .keys(rows)
                                                         .projectionExpression("item_id,price")
                                                         .build();
        Map<String, KeysAndAttributes> table = new HashMap<>();
        table.put(menuTable, requestColumWithIds);

        return BatchGetItemRequest.builder().requestItems(table).build();
    }

    public void save(BatchGetItemResponse response, Map<String, Integer> found) {
        List<Map<String, AttributeValue>> rows = response.responses().get(menuTable);
        if (rows != null) {
            for (Map<String, AttributeValue> row : rows) {
                found.put(row.get("item_id").s(), Integer.parseInt(row.get("price").n()));
            }
        }
    }
}
