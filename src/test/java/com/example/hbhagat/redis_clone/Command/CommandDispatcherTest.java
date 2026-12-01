package com.example.hbhagat.redis_clone.Command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class CommandDispatcherTest {
	private static CommandHandler handler(String name, Function<RedisCommand, byte[]> body) {
		return new CommandHandler() {
			@Override
			public String command() {
				return name;
			}

			@Override
			public byte[] execute(RedisCommand command) {
				return body.apply(command);
			}
		};
	}

	private static String reply(CommandDispatcher dispatcher, String name) {
		return new String(dispatcher.dispatch(RedisCommand.of(name)), StandardCharsets.UTF_8);
	}

	@Test
	void redisExceptionBecomesAnErrorReply() {
		CommandDispatcher dispatcher = new CommandDispatcher(List.of(
			handler("UNKNOWN", command -> new byte[0]),
			handler("BAD", command -> {
				throw new RedisException("ERR value is not an integer or out of range");
			})
		));

		assertEquals("-ERR value is not an integer or out of range\r\n", reply(dispatcher, "BAD"));
	}

	@Test
	void unexpectedExceptionBecomesInternalErrorReply() {
		CommandDispatcher dispatcher = new CommandDispatcher(List.of(
			handler("UNKNOWN", command -> new byte[0]),
			handler("BUG", command -> {
				throw new IllegalStateException("boom");
			})
		));

		assertEquals("-ERR internal error\r\n", reply(dispatcher, "BUG"));
	}

	@Test
	void argumentsParseLongThrowsRedisException() {
		RedisException error = org.junit.jupiter.api.Assertions.assertThrows(RedisException.class, () -> Arguments.parseLong("abc"));

		assertEquals(Arguments.NOT_AN_INTEGER, error.getMessage());
	}
}
