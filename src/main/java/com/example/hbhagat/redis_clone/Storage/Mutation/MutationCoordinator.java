package com.example.hbhagat.redis_clone.Storage.Mutation;

import java.util.function.Supplier;

import com.example.hbhagat.redis_clone.Storage.Persistence.AppendOnlyFileManager;
import org.springframework.stereotype.Component;

@Component
public final class MutationCoordinator {
	private final AppendOnlyFileManager aofManager;

	public MutationCoordinator(AppendOnlyFileManager aofManager) {
		this.aofManager = aofManager;
	}

	public void execute(Supplier<Mutation> mutationSupplier) {
		if (mutationSupplier == null) {
			return;
		}

		aofManager.executeMutation(mutationSupplier);
	}

	public boolean writesDisabled() {
		return aofManager.writesDisabled();
	}

	public <T> T runExclusively(Supplier<T> work) {
		return aofManager.runExclusively(work);
	}
}
