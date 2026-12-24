package com.retail.oms.infrastructure.redis;

import com.retail.oms.application.exception.ProjectionUnavailableException;
import com.retail.oms.application.model.AtpEntry;
import com.retail.oms.application.port.out.AvailabilityProjectionPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Sku;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * One hash per SKU ({@code oms:atp:{sku}}, field = center id), so that an availability query is a single HGETALL.
 * Values are {@code version|atp|updatedAt}.
 */
@Component
class RedisAvailabilityProjection implements AvailabilityProjectionPort {
    private static final RedisScript<Long> PUT_IF_NEWER = RedisScript.of("""
            local current = redis.call('HGET', KEYS[1], ARGV[1])
            if current and tonumber(string.match(current, '^(%d+)|')) >= tonumber(ARGV[2]) then
              return 0
            end
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[3])
            return 1
            """, Long.class);

    private final StringRedisTemplate redis;

    RedisAvailabilityProjection(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public List<AtpEntry> findBySku(Sku sku) {
        try {
            Map<String, String> centers = redis.<String, String>opsForHash().entries(key(sku));
            return centers.entrySet().stream().map(e -> parse(sku, e.getKey(), e.getValue())).toList();
        } catch (DataAccessException e) {
            throw new ProjectionUnavailableException("availability projection cannot be read", e);
        }
    }

    @Override
    public void putIfNewer(AtpEntry entry) {
        try {
            redis.execute(PUT_IF_NEWER, List.of(key(entry.sku())), entry.centerId().value(),
                    Long.toString(entry.version()), entry.atp() + "|" + entry.updatedAt());
        } catch (DataAccessException e) {
            throw new ProjectionUnavailableException("availability projection cannot be written", e);
        }
    }

    private static String key(Sku sku) {
        return "oms:atp:" + sku.value();
    }

    private static AtpEntry parse(Sku sku, String centerId, String value) {
        String[] parts = value.split("\\|", 3);
        return new AtpEntry(sku, new CenterId(centerId), Long.parseLong(parts[1]), Long.parseLong(parts[0]),
                Instant.parse(parts[2]));
    }
}
