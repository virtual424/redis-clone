package com.example.hbhagat.redis_clone.Protocol;

public final class RespConstants {
	private RespConstants() {}

	public static final byte[] OK = new RespSimpleString("OK").encode();
}
