package com.example.hbhagat.redis_clone.Config;

import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import org.springframework.util.unit.DataSize;

@Setter
@Getter
@Component
@ConfigurationProperties(prefix = "redis")
public class RedisProperties {
	private String host = "localhost";
	private int port = 6379;
	private int maxClients = 100;
	private int keysLimit = 100;
	private double evictionRatio = 0.40;
	private String evictionStrategy = "allkeys-random";
	private long activeExpireIntervalMs = 100;
	private String aofFile = "appendonly.aof";
	private DataSize readChunkSize = DataSize.ofKilobytes(16);
	private DataSize maxQueryBufferSize = DataSize.ofMegabytes(64);

	@PostConstruct
	void validate() {
		if (activeExpireIntervalMs <= 0) {
			throw new IllegalStateException("redis.active-expire-interval-ms must be positive");
		}

		long chunk = readChunkSize.toBytes();
		long max = maxQueryBufferSize.toBytes();

		if (chunk <= 0) {
			throw new IllegalStateException("redis.read-chunk-size must be positive");
		}

		if (max < chunk) {
			throw new IllegalStateException("redis.max-query-buffer-size must be at least redis.read-chunk-size");
		}

		if (max > Integer.MAX_VALUE - 8) {
			throw new IllegalStateException("redis.max-query-buffer-size must be below 2GB");
		}
	}
}
