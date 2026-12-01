package com.example.hbhagat.redis_clone.Server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.hbhagat.redis_clone.support.RespClient;
import com.example.hbhagat.redis_clone.support.TestRedis;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NestedArrayAttackTest {
	@TempDir
	Path dir;

	@Test
	void nestedArrayClosesOnlyThatClient() throws Exception {
		try (TestRedis redis = new TestRedis(dir.resolve("a.aof"))) {
			try (RespClient attacker = redis.client()) {
				try {
					attacker.sendRaw("*1\r\n".repeat(100_000).getBytes(StandardCharsets.UTF_8));
				} catch (IOException expected) {
				}

				assertTrue(attacker.isClosedByServer());
			}

			try (RespClient client = redis.client()) {
				assertEquals("PONG", client.call("PING"));
			}
		}
	}
}
