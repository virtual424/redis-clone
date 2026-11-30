package com.example.hbhagat.redis_clone.Storage.Expiration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public final class VolatileKeyIndex {
	private final List<String> keys = new ArrayList<>();
	private final Map<String, Integer> positions = new HashMap<>();

	public synchronized void add(String key) {
		if (positions.containsKey(key)) {
			return;
		}

		positions.put(key, keys.size());
		keys.add(key);
	}

	public synchronized void remove(String key) {
		Integer position = positions.remove(key);

		if (position == null) {
			return;
		}

		int last = keys.size() - 1;
		String lastKey = keys.remove(last);

		if (position != last) {
			keys.set(position, lastKey);
			positions.put(lastKey, position);
		}
	}

	public synchronized List<String> sample(int count) {
		int size = keys.size();

		if (size <= count) {
			return new ArrayList<>(keys);
		}

		ThreadLocalRandom random = ThreadLocalRandom.current();
		Map<Integer, Integer> swapped = new HashMap<>();
		List<String> result = new ArrayList<>(count);

		for (int i = 0; i < count; i++) {
			int j = i + random.nextInt(size - i);
			int valueAtJ = swapped.getOrDefault(j, j);
			swapped.put(j, swapped.getOrDefault(i, i));
			result.add(keys.get(valueAtJ));
		}

		return result;
	}

	public synchronized int size() {
		return keys.size();
	}
}
