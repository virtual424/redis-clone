package com.example.hbhagat.redis_clone.Command.handler;

import com.example.hbhagat.redis_clone.Command.Arguments;
import com.example.hbhagat.redis_clone.Command.CommandHandler;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Command.RedisException;
import com.example.hbhagat.redis_clone.Config.RedisProperties;
import com.example.hbhagat.redis_clone.Protocol.RespBulkString;
import com.example.hbhagat.redis_clone.Protocol.RespConstants;
import com.example.hbhagat.redis_clone.Protocol.RespError;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import com.example.hbhagat.redis_clone.Storage.Core.RedisObject;
import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;
import com.example.hbhagat.redis_clone.Storage.Eviction.EvictionManager;
import com.example.hbhagat.redis_clone.Storage.Mutation.Mutation;
import com.example.hbhagat.redis_clone.Storage.Mutation.MutationCoordinator;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class SET implements CommandHandler {
	private static final String SYNTAX_ERROR = "ERR syntax error";
	private static final String INVALID_EXPIRATION = "ERR invalid expire time in 'set' command";
	private final RedisStore store;
	private final RedisProperties properties;
	private final EvictionManager evictionManager;
	private final MutationCoordinator mutationCoordinator;

	@Override
	public String command() {
		return "SET";
	}

	@Override
	public byte[] execute(RedisCommand command) {
		List<RespBulkString> args = command.arguments();

		if (args.size() < 2) {
			return new RespError("ERR wrong number of arguments for 'SET' command").encode();
		}

		String key = args.get(0).utf8();
		byte[] value = args.get(1).value();
		long expirationMs = parseExpiration(args);

		mutationCoordinator.execute(() -> {
			List<RedisCommand> mutations = new ArrayList<>();
			RedisObject existing = store.peek(key);

			if (existing != null && existing.isExpired()) {
				store.deleteIfSame(key, existing);
				existing = null;
			}

			boolean newKey = existing == null;
			int keysLimit = properties.getKeysLimit();

			if (newKey && keysLimit > 0 && store.size() >= keysLimit) {
				List<String> selectedKeys = evictionManager.selectKeys(store);

				for (String evictedKey : selectedKeys) {
					if (evictedKey == null) {
						continue;
					}

					RedisObject evictedObject = store.peek(evictedKey);

					if (evictedObject == null) {
						continue;
					}

					if (store.deleteIfSame(evictedKey, evictedObject)) {
						mutations.add(RedisCommand.of("DEL", evictedKey));
					}
				}
			}

			RedisObject object = store.newObject(value, expirationMs);
			store.put(key, object);
			mutations.add(RedisCommand.ofBytes("SET", args.get(0).value(), value));

			if (object.hasExpiration()) {
				mutations.add(RedisCommand.of("PEXPIREAT", key, String.valueOf(object.getExpiresAt())));
			}

			return new Mutation(mutations);
		});

		return RespConstants.OK;
	}

	private long parseExpiration(List<RespBulkString> args) {
		long expirationMs = -1;

		for (int i = 2; i < args.size(); i++) {
			String option = args.get(i).utf8().toUpperCase(Locale.ROOT);

			if (!option.equals("EX") || ++i >= args.size()) {
				throw new RedisException(SYNTAX_ERROR);
			}

			long seconds = Arguments.parseLong(args.get(i).utf8(), INVALID_EXPIRATION);

			if (seconds <= 0) {
				throw new RedisException(INVALID_EXPIRATION);
			}

			expirationMs = Arguments.multiplyExact(seconds, 1000L, INVALID_EXPIRATION);
		}

		return expirationMs;
	}
}
