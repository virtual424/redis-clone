package com.example.hbhagat.redis_clone;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class RedisCloneApplication {

	public static void main(String[] args) {
		/*
		 * Spring Boot registers a JVM shutdown hook that closes
		 * the context on Ctrl+C or docker stop. Closing the
		 * context calls each bean's @PreDestroy, dependents
		 * first: AsyncRedisServer stops before the
		 * AppendOnlyFileManager it writes through.
		 */
		SpringApplication.run(RedisCloneApplication.class, args);
	}
}
