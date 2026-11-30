package com.example.hbhagat.redis_clone.Command.handler;

import com.example.hbhagat.redis_clone.Command.CommandHandler;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Protocol.RespConstants;
import com.example.hbhagat.redis_clone.Storage.Persistence.AppendOnlyFileManager;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class BGREWRITEAOF implements CommandHandler {
	private final AppendOnlyFileManager aofManager;

	@Override
	public String command() {
		return "BGREWRITEAOF";
	}

	@Override
	public byte[] execute(RedisCommand command) {
		if (command.size() != 0) {
			return new com.example.hbhagat.redis_clone.Protocol.RespError(
				"ERR wrong number of arguments for 'bgrewriteaof' command"
			)
				.encode();
		}

		aofManager.rewrite();

		return RespConstants.OK;
	}
}
