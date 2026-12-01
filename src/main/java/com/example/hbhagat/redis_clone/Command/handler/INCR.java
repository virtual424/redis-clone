package com.example.hbhagat.redis_clone.Command.handler;

import com.example.hbhagat.redis_clone.Command.Arguments;
import com.example.hbhagat.redis_clone.Command.CommandHandler;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Command.RedisException;
import com.example.hbhagat.redis_clone.Protocol.RespError;
import com.example.hbhagat.redis_clone.Protocol.RespInteger;
import com.example.hbhagat.redis_clone.Storage.Mutation.Mutation;
import com.example.hbhagat.redis_clone.Storage.Mutation.MutationCoordinator;
import com.example.hbhagat.redis_clone.Storage.Core.RedisObject;
import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;
import java.nio.charset.StandardCharsets;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class INCR implements CommandHandler {
	private final RedisStore store;
	private final MutationCoordinator mutationCoordinator;

	@Override
	public String command() {
		return "INCR";
	}

	@Override
	public byte[] execute(RedisCommand command) {
		if (command.size() != 1) {
			return new RespError("ERR wrong number of arguments for 'incr' command").encode();
		}

		String key = command.argument(0);
		long[] result = { 0 };

		mutationCoordinator.execute(() -> {
			RedisObject object = store.peek(key);

			if (object == null) {
				object =
					store.newObject(
						"0".getBytes(StandardCharsets.UTF_8),
						-1,
						RedisObject.TYPE_STRING,
						RedisObject.ENCODING_INT
					);

				store.put(key, object);
			}

			if (object.isExpired()) {
				store.deleteIfSame(key, object);

				object =
					store.newObject(
						"0".getBytes(StandardCharsets.UTF_8),
						-1,
						RedisObject.TYPE_STRING,
						RedisObject.ENCODING_INT
					);

				store.put(key, object);
			}

			if (!object.isString()) {
				throw new RedisException("WRONGTYPE Operation against a key holding the wrong kind of value");
			}

			if (!object.isIntegerEncoded()) {
				throw new RedisException(Arguments.NOT_AN_INTEGER);
			}

			long current = Arguments.parseLong(new String(object.getValue(), StandardCharsets.UTF_8));

			if (current == Long.MAX_VALUE) {
				throw new RedisException("ERR increment or decrement would overflow");
			}

			long incremented = current + 1;
			byte[] newValue = String.valueOf(incremented).getBytes(StandardCharsets.UTF_8);
			RedisObject newObject = store.newObject(newValue, -1, RedisObject.TYPE_STRING, RedisObject.ENCODING_INT);
			newObject.setExpiration(object.getExpiresAt());
			store.put(key, newObject);
			result[0] = incremented;

			return new Mutation(List.of(command));
		});

		return new RespInteger(result[0]).encode();
	}
}
