package com.example.hbhagat.redis_clone.Storage.Persistence;

import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Command.RedisException;
import com.example.hbhagat.redis_clone.Config.RedisProperties;
import com.example.hbhagat.redis_clone.Protocol.RespArray;
import com.example.hbhagat.redis_clone.Protocol.RespBulkString;
import com.example.hbhagat.redis_clone.Protocol.RespValue;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import jakarta.annotation.PreDestroy;

import com.example.hbhagat.redis_clone.Storage.Core.RedisObject;
import com.example.hbhagat.redis_clone.Storage.Core.RedisStore;
import com.example.hbhagat.redis_clone.Storage.Mutation.Mutation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public final class AppendOnlyFileManager {
	private static final Logger log = LoggerFactory.getLogger(AppendOnlyFileManager.class);
	private static final String MISCONF = "MISCONF Errors writing to the AOF file, writes are disabled until the disk problem is fixed";
	private final RedisProperties properties;
	private final RedisStore store;
	private final ReentrantLock mutationLock = new ReentrantLock(true);
	private final AtomicBoolean rewriting = new AtomicBoolean(false);
	private final Object rewriteBufferLock = new Object();
	private final List<RedisCommand> rewriteBuffer = new ArrayList<>();
	private volatile boolean loading = false;
	private volatile boolean writesDisabled = false;

	private final ExecutorService rewriteExecutor = Executors.newSingleThreadExecutor(runnable -> {
		Thread thread = new Thread(runnable, "aof-rewrite");
		thread.setDaemon(true);

		return thread;
	});

	public AppendOnlyFileManager(RedisProperties properties, RedisStore store) {
		this.properties = properties;
		this.store = store;
	}

	public void executeMutation(Supplier<Mutation> mutationSupplier) {
		if (mutationSupplier == null) {
			return;
		}

		mutationLock.lock();

		try {
			if (writesDisabled) {
				if (!aofWritable()) {
					throw new RedisException(MISCONF);
				}

				writesDisabled = false;
				log.info("AOF is writable again, accepting writes");
			}

			Mutation mutation = mutationSupplier.get();

			if (mutation == null || mutation.isEmpty()) {
				return;
			}

			appendMutationInternal(mutation);
		} finally {
			mutationLock.unlock();
		}
	}

	public <T> T runExclusively(Supplier<T> work) {
		mutationLock.lock();

		try {
			return work.get();
		} finally {
			mutationLock.unlock();
		}
	}

	private void appendMutationInternal(Mutation mutation) {
		if (mutation == null || mutation.isEmpty() || loading) {
			return;
		}

		List<RedisCommand> commands = mutation.commands();
		appendCommands(commands);

		if (rewriting.get()) {
			synchronized (rewriteBufferLock) {
				rewriteBuffer.addAll(commands);
			}
		}
	}

	private void appendCommands(List<RedisCommand> commands) {
		if (commands == null || commands.isEmpty()) {
			return;
		}

		Path aofPath = Path.of(properties.getAofFile());

		try {
			Path parent = aofPath.toAbsolutePath().getParent();

			if (parent != null) {
				Files.createDirectories(parent);
			}

			try (
				OutputStream output = Files.newOutputStream(
					aofPath,
					StandardOpenOption.CREATE,
					StandardOpenOption.WRITE,
					StandardOpenOption.APPEND
				)
			) {
				for (RedisCommand command : commands) {
					output.write(commandToResp(command));
				}

				output.flush();
			}
		} catch (IOException e) {
			writesDisabled = true;
			log.error("Unable to write AOF file {}, refusing writes until it is writable", aofPath, e);

			throw new RedisException(MISCONF);
		}
	}

	private boolean aofWritable() {
		Path aofPath = Path.of(properties.getAofFile());

		try {
			Path parent = aofPath.toAbsolutePath().getParent();

			if (parent != null) {
				Files.createDirectories(parent);
			}

			Files.newOutputStream(aofPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND).close();

			return true;
		} catch (IOException e) {
			return false;
		}
	}

	public boolean writesDisabled() {
		return writesDisabled;
	}

	private byte[] commandToResp(RedisCommand command) {
		List<RespValue> values = new ArrayList<>();
		values.add(new RespBulkString(command.name().getBytes(StandardCharsets.UTF_8)));
		values.addAll(command.arguments());

		return new RespArray(values).encode();
	}

	public void beginLoading() {
		loading = true;
	}

	public void endLoading() {
		loading = false;
	}

	public void rewrite() {
		mutationLock.lock();

		try {
			if (!rewriting.compareAndSet(false, true)) {
				return;
			}

			synchronized (rewriteBufferLock) {
				rewriteBuffer.clear();
			}

			List<RedisCommand> snapshot = snapshotStore();
			rewriteExecutor.submit(() -> performRewrite(snapshot));
		} finally {
			mutationLock.unlock();
		}
	}

	private List<RedisCommand> snapshotStore() {
		List<RedisCommand> snapshot = new ArrayList<>();

		for (var entry : store.entriesSnapshot()) {
			String key = entry.getKey();
			RedisObject object = entry.getValue();

			if (object == null) {
				continue;
			}

			if (object.isExpired()) {
				continue;
			}

			byte[] value = object.copyValue();
			snapshot.add(RedisCommand.ofMixed("SET", key, value));

			if (object.hasExpiration()) {
				snapshot.add(RedisCommand.of("PEXPIREAT", key, String.valueOf(object.getExpiresAt())));
			}
		}

		return snapshot;
	}

	private void performRewrite(List<RedisCommand> snapshot) {
		Path target = Path.of(properties.getAofFile());
		Path temp = Path.of(properties.getAofFile() + ".rewrite");

		try {
			Files.deleteIfExists(temp);
			writeCommands(temp, snapshot);
			mutationLock.lock();

			try {
				List<RedisCommand> pending;

				synchronized (rewriteBufferLock) {
					pending = List.copyOf(rewriteBuffer);
					rewriteBuffer.clear();
				}

				appendCommandsToFile(temp, pending);
				moveAtomically(temp, target);
				rewriting.set(false);
			} finally {
				mutationLock.unlock();
			}
		} catch (Exception e) {
			rewriting.set(false);

			synchronized (rewriteBufferLock) {
				rewriteBuffer.clear();
			}

			try {
				Files.deleteIfExists(temp);
			} catch (IOException ignored) {
			}

			throw new IllegalStateException("AOF rewrite failed", e);
		}
	}

	private void writeCommands(Path path, List<RedisCommand> commands) {
		try {
			Path parent = path.toAbsolutePath().getParent();

			if (parent != null) {
				Files.createDirectories(parent);
			}

			try (
				OutputStream output = Files.newOutputStream(
					path,
					StandardOpenOption.CREATE,
					StandardOpenOption.WRITE,
					StandardOpenOption.TRUNCATE_EXISTING
				)
			) {
				for (RedisCommand command : commands) {
					output.write(commandToResp(command));
				}

				output.flush();
			}
		} catch (IOException e) {
			throw new IllegalStateException("Unable to create AOF rewrite file: " + path, e);
		}
	}

	private void appendCommandsToFile(Path path, List<RedisCommand> commands) {
		if (commands == null || commands.isEmpty()) {
			return;
		}

		try (
			OutputStream output = Files.newOutputStream(
				path,
				StandardOpenOption.CREATE,
				StandardOpenOption.WRITE,
				StandardOpenOption.APPEND
			)
		) {
			for (RedisCommand command : commands) {
				output.write(commandToResp(command));
			}

			output.flush();
		} catch (IOException e) {
			throw new IllegalStateException("Unable to append rewrite buffer", e);
		}
	}

	private void moveAtomically(Path source, Path target) throws IOException {
		try {
			Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
		} catch (AtomicMoveNotSupportedException e) {
			Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
		}
	}

	@PreDestroy
	public void shutdown() {
		rewriteExecutor.shutdown();
	}
}
