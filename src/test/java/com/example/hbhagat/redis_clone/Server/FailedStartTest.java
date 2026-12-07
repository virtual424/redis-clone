package com.example.hbhagat.redis_clone.Server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.hbhagat.redis_clone.RedisCloneApplication;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FailedStartTest {
	@TempDir
	Path dir;

	@Test
	void serverExitsWhenPortIsTaken() throws Exception {
		try (ServerSocket taken = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
			assertExitsWithFailure(taken.getLocalPort(), "Redis server failed to start");
		}
	}

	@Test
	void serverExitsWhenAofIsCorrupted() throws Exception {
		Files.writeString(dir.resolve("appendonly.aof"), "this is not RESP\r\n");
		assertExitsWithFailure(0, "AOF file is corrupted");
	}

	private void assertExitsWithFailure(int port, String expectedLog) throws Exception {
		Path output = dir.resolve("output.log");
		Process process = new ProcessBuilder(
			Path.of(System.getProperty("java.home"), "bin", "java").toString(),
			"-cp",
			System.getProperty("java.class.path"),
			RedisCloneApplication.class.getName(),
			"--redis.host=127.0.0.1",
			"--redis.port=" + port,
			"--redis.aof-file=" + dir.resolve("appendonly.aof")
		).redirectErrorStream(true).redirectOutput(output.toFile()).start();

		try {
			assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the process is still running");
			String log = Files.readString(output);
			assertEquals(1, process.exitValue(), log);
			assertTrue(log.contains(expectedLog), log);
		} finally {
			process.destroyForcibly().waitFor();
		}
	}
}
