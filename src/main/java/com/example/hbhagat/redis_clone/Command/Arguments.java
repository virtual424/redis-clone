package com.example.hbhagat.redis_clone.Command;

public final class Arguments {
	public static final String NOT_AN_INTEGER = "ERR value is not an integer or out of range";

	private Arguments() {}

	public static long parseLong(String value) {
		return parseLong(value, NOT_AN_INTEGER);
	}

	public static long parseLong(String value, String errorMessage) {
		try {
			return Long.parseLong(value);
		} catch (NumberFormatException e) {
			throw new RedisException(errorMessage);
		}
	}

	public static long multiplyExact(long a, long b, String errorMessage) {
		try {
			return Math.multiplyExact(a, b);
		} catch (ArithmeticException e) {
			throw new RedisException(errorMessage);
		}
	}
}
