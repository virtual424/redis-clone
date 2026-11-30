package com.example.hbhagat.redis_clone.Storage.Eviction;

public final class LRUClock {
	private static final long CLOCK_MASK = 0x00FFFFFFL;

	private LRUClock() {}

	public static long currentClock() {
		return (System.currentTimeMillis() / 1000L) & CLOCK_MASK;
	}

	public static long idleTime(long lastAccessedAt) {
		long current = currentClock();

		if (current >= lastAccessedAt) {
			return current - lastAccessedAt;
		}

		return (CLOCK_MASK - lastAccessedAt) + current;
	}
}
