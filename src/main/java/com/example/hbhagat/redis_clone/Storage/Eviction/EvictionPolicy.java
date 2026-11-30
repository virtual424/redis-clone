package com.example.hbhagat.redis_clone.Storage.Eviction;

import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;

import java.util.List;

public interface EvictionPolicy {
	List<String> selectKeys(RedisStore store, int keysLimit, double evictionRatio);
	String name();
}
