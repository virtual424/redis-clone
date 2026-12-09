package com.example.hbhagat.redis_clone.Storage.Mutation;

import java.util.function.Supplier;

import com.example.hbhagat.redis_clone.Storage.Persistence.AppendOnlyFileManager;
import org.springframework.stereotype.Component;

@Component
public final class MutationCoordinator {
	private final WriteLock writeLock;
	private final AppendOnlyFileManager aofManager;

	public MutationCoordinator(WriteLock writeLock, AppendOnlyFileManager aofManager) {
		this.writeLock = writeLock;
		this.aofManager = aofManager;
	}

	public void execute(Supplier<Mutation> mutationSupplier) {
		if (mutationSupplier == null) {
			return;
		}

		writeLock.run(() -> {
			aofManager.ensureWritable();
			Mutation mutation = mutationSupplier.get();

			if (mutation != null && !mutation.isEmpty()) {
				aofManager.append(mutation.commands());
			}
		});
	}

	public boolean writesDisabled() {
		return aofManager.writesDisabled();
	}

	public <T> T runExclusively(Supplier<T> work) {
		return writeLock.call(work);
	}
}
