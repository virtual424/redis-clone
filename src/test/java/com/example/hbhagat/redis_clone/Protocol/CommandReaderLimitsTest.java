package com.example.hbhagat.redis_clone.Protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.example.hbhagat.redis_clone.Command.RedisCommand;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class CommandReaderLimitsTest {
	@Test
	void customLimitRejectsUnparsedBytesBeyondIt() throws IOException {
		CommandReader reader = new CommandReader(8, 32);
		byte[] partial = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100\r\n".getBytes(StandardCharsets.UTF_8);

		IOException error = assertThrows(IOException.class, () -> {
			reader.accept(partial, partial.length);
			reader.accept(partial, partial.length);
		});

		assertEquals("Query buffer limit exceeded", error.getMessage());
	}

	@Test
	void customLimitStillDecodesCommandsThatFit() throws IOException {
		CommandReader reader = new CommandReader(8, 64);
		byte[] frame = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8);
		List<RedisCommand> commands = reader.accept(frame, frame.length);

		assertEquals(1, commands.size());
		assertEquals("PING", commands.get(0).name());
		assertEquals(0, reader.pendingBytes());
	}

	@Test
	void invalidSizesAreRejected() {
		assertThrows(IllegalArgumentException.class, () -> new CommandReader(0, 1024));
		assertThrows(IllegalArgumentException.class, () -> new CommandReader(1024, 512));
	}
}
