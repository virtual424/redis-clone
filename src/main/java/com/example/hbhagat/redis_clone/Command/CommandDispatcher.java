package com.example.hbhagat.redis_clone.Command;

import com.example.hbhagat.redis_clone.Protocol.RespError;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public final class CommandDispatcher {
	private static final Logger log = LoggerFactory.getLogger(CommandDispatcher.class);
	private final Map<String, CommandHandler> handlers;

	public CommandDispatcher(List<CommandHandler> commandHandlers) {
		this.handlers =
			commandHandlers
				.stream()
				.collect(Collectors.toUnmodifiableMap(handler -> handler.command().toUpperCase(), Function.identity()));
	}

	public byte[] dispatch(RedisCommand command) {
		CommandHandler handler = command == null ? null : handlers.get(command.name().toUpperCase());

		if (handler == null) {
			handler = handlers.get("UNKNOWN");
		}

		try {
			return handler.execute(command);
		} catch (RedisException e) {
			return new RespError(e.getMessage()).encode();
		} catch (RuntimeException e) {
			log.error("Unexpected error in {}", handler.command(), e);

			return new RespError("ERR internal error").encode();
		}
	}
}
