package com.example.hbhagat.redis_clone.Command;

public final class RedisException extends RuntimeException {
	public RedisException(String message) {
		super(message, null, false, false);
	}
}
