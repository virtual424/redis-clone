package com.example.hbhagat.redis_clone.Command.handler;

import com.example.hbhagat.redis_clone.Command.Arguments;
import com.example.hbhagat.redis_clone.Command.CommandHandler;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Protocol.RespConstants;
import com.example.hbhagat.redis_clone.Protocol.RespError;
import com.example.hbhagat.redis_clone.Storage.Core.RedisObject;
import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;
import com.example.hbhagat.redis_clone.Storage.Mutation.Mutation;
import com.example.hbhagat.redis_clone.Storage.Mutation.MutationCoordinator;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class PEXPIREAT implements CommandHandler {
	private final RedisStore store;
	private final MutationCoordinator mutationCoordinator;

	@Override
	public String command() {
		return "PEXPIREAT";
	}

	@Override
	public byte[] execute(RedisCommand command) {
		if (command.size() != 2) {
			return new RespError("ERR wrong number of arguments for 'pexpireat' command").encode();
		}

		String key = command.argument(0);
		long expiresAt = Arguments.parseLong(command.argument(1));

		long[] result = { 0 };

		mutationCoordinator.execute(() -> {
			RedisObject object = store.peek(key);

			if (object == null) {
				return Mutation.empty();
			}

			if (object.isExpired() || expiresAt <= System.currentTimeMillis()) {
				boolean wasLive = !object.isExpired();

				if (store.deleteIfSame(key, object)) {
					result[0] = wasLive ? 1 : 0;

					return new Mutation(List.of(RedisCommand.of("DEL", key)));
				}

				return Mutation.empty();
			}

			store.setExpiration(key, object, expiresAt);
			result[0] = 1;

			return new Mutation(List.of(command));
		});

		return result[0] == 1 ? RespConstants.ONE : RespConstants.ZERO;
	}
}
