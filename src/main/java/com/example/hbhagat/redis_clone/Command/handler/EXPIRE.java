package com.example.hbhagat.redis_clone.Command.handler;

import com.example.hbhagat.redis_clone.Command.Arguments;
import com.example.hbhagat.redis_clone.Command.CommandHandler;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Protocol.RespConstants;
import com.example.hbhagat.redis_clone.Protocol.RespError;
import com.example.hbhagat.redis_clone.Storage.Mutation.Mutation;
import com.example.hbhagat.redis_clone.Storage.Mutation.MutationCoordinator;
import com.example.hbhagat.redis_clone.Storage.Core.RedisObject;
import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class EXPIRE implements CommandHandler {
	private final RedisStore store;
	private final MutationCoordinator mutationCoordinator;

	@Override
	public String command() {
		return "EXPIRE";
	}

	@Override
	public byte[] execute(RedisCommand command) {
		if (command.size() != 2) {
			return new RespError("ERR wrong number of arguments for 'expire' command").encode();
		}

		String key = command.argument(0);
		long seconds = Arguments.parseLong(command.argument(1));

		if (seconds < 0) {
			return RespConstants.ZERO;
		}

		final long[] result = { 0 };

		mutationCoordinator.execute(() -> {
			RedisObject object = store.peek(key);

			if (object == null) {
				return Mutation.empty();
			}

			if (object.isExpired()) {
				store.deleteIfSame(key, object);

				return Mutation.empty();
			}

			long expiresAt;

			try {
				expiresAt = Math.addExact(System.currentTimeMillis(), Math.multiplyExact(seconds, 1000L));
			} catch (ArithmeticException e) {
				return Mutation.empty();
			}

			store.setExpiration(key, object, expiresAt);
			result[0] = 1;

			return new Mutation(java.util.List.of(RedisCommand.of("PEXPIREAT", key, String.valueOf(expiresAt))));
		});

		return result[0] == 1 ? RespConstants.ONE : RespConstants.ZERO;
	}
}
