package www.almato.com.helper;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;
import www.almato.com.db.CommonMenuDB;
import com.allmato.common.table.Item;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static www.almato.com.constants.AllmatoConstants.REDIS_DISTRIBUTED_LOCK_PREFIX;
import static www.almato.com.constants.AllmatoConstants.REDIS_MENU_CHUNK_PREFIX;

@Component
public class RedisInjectHelper {

    @Autowired
    RedisTemplate<String, Object> redisTemplate;

    @Autowired
    CommonMenuDB commonMenuDB;

    public List<Item> injectAndReturn(int startRank) throws InterruptedException {

        int key = startRank/100;

        boolean isInjected = redisTemplate.hasKey(REDIS_MENU_CHUNK_PREFIX+key);

        while (!isInjected) {
            boolean getLock = redisTemplate.opsForValue().setIfAbsent(REDIS_DISTRIBUTED_LOCK_PREFIX+key, "ANY VALUE", 10, TimeUnit.SECONDS);
            if (getLock) {
                try {

                    List<Item> items = commonMenuDB.getItemsByRank(startRank);
                    redisTemplate.opsForValue().set(REDIS_MENU_CHUNK_PREFIX+key, items);

                } finally {
                    redisTemplate.delete(REDIS_DISTRIBUTED_LOCK_PREFIX+key);
                }
            }
            Thread.sleep(30);
            isInjected = redisTemplate.hasKey(REDIS_MENU_CHUNK_PREFIX+key);
        }

        return (List<Item>) redisTemplate.opsForValue().get(REDIS_MENU_CHUNK_PREFIX+key);
    }
}
