package com.example.hbhagat.redis_clone.Server;

import com.example.hbhagat.redis_clone.Command.CommandDispatcher;
import com.example.hbhagat.redis_clone.Command.RedisCommand;
import com.example.hbhagat.redis_clone.Config.RedisProperties;
import com.example.hbhagat.redis_clone.Protocol.CommandReader;
import com.example.hbhagat.redis_clone.Storage.Mutation.MutationCoordinator;
import com.example.hbhagat.redis_clone.Storage.Persistence.AofLoader;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.jspecify.annotations.NonNull;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class AsyncRedisServer implements CommandLineRunner {
	private static final Logger log = LoggerFactory.getLogger(AsyncRedisServer.class);
	private final RedisProperties redisProperties;
	private final CommandDispatcher commandDispatcher;
	private final ServerLifecycle lifecycle;
	private final AofLoader aofLoader;
	private final MutationCoordinator mutationCoordinator;
	private final Map<SocketChannel, ClientConnection> clients = new ConcurrentHashMap<>();

	private final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
		Thread thread = new Thread(runnable, "redis-event-loop");
		thread.setDaemon(true);

		return thread;
	});
	private volatile Selector selector;
	private volatile ServerSocketChannel serverChannel;
	private volatile int boundPort = -1;

	private void start() throws IOException {
		log.info("Starting asynchronous TCP server on {}:{}", redisProperties.getHost(), redisProperties.getPort());
		aofLoader.load();

		try (ServerSocketChannel server = ServerSocketChannel.open(); Selector openedSelector = Selector.open()) {
			this.serverChannel = server;
			this.selector = openedSelector;
			server.bind(new InetSocketAddress(redisProperties.getHost(), redisProperties.getPort()));
			boundPort = ((InetSocketAddress) server.getLocalAddress()).getPort();
			server.configureBlocking(false);
			server.register(openedSelector, SelectionKey.OP_ACCEPT);
			log.info("Server listening on port {}", boundPort);
			eventLoop(server, openedSelector);
		} finally {
			closeAllClients();
			this.serverChannel = null;
			this.selector = null;
			this.boundPort = -1;
			lifecycle.requestShutdownAndWait();
		}
	}

	private void eventLoop(ServerSocketChannel server, Selector selector) {
		while (!lifecycle.isShuttingDown()) {
			int ready;

			try {
				ready = selector.select();
			} catch (IOException e) {
				if (lifecycle.isShuttingDown()) {
					break;
				}

				log.error("Selector failure", e);
				break;
			}

			if (lifecycle.isShuttingDown()) {
				break;
			}

			if (ready == 0) {
				continue;
			}

			if (!lifecycle.tryEnterBusy()) {
				if (lifecycle.isShuttingDown()) {
					break;
				}

				continue;
			}

			try {
				processSelectedKeys(selector);
			} finally {
				lifecycle.finishBusy();
			}
		}
	}

	private void processSelectedKeys(Selector selector) {
		Iterator<SelectionKey> iterator = selector.selectedKeys().iterator();

		while (iterator.hasNext()) {
			SelectionKey key = iterator.next();
			iterator.remove();

			if (!key.isValid()) {
				continue;
			}

			try {
				if (key.isAcceptable()) {
					if (!lifecycle.isShuttingDown()) {
						acceptClient((ServerSocketChannel) key.channel(), selector);
					}
				} else if (key.isReadable()) {
					readClient(key);
				}
			} catch (IOException e) {
				closeClientQuietly(key);
			} catch (Exception | StackOverflowError e) {
				log.warn("Closing client after error: {}", e.toString());
				closeClientQuietly(key);
			}
		}
	}

	private void acceptClient(ServerSocketChannel server, Selector selector) throws IOException {
		SocketChannel client = server.accept();

		if (client == null) {
			return;
		}

		if (lifecycle.isShuttingDown()) {
			client.close();
			return;
		}

		if (clients.size() >= redisProperties.getMaxClients()) {
			client.write(
				ByteBuffer.wrap("-ERR max number of clients reached\r\n".getBytes(StandardCharsets.US_ASCII))
			);
			client.close();

			return;
		}

		client.configureBlocking(false);
		CommandReader reader = new CommandReader(
				Math.toIntExact(redisProperties.getReadChunkSize().toBytes()),
				Math.toIntExact(redisProperties.getMaxQueryBufferSize().toBytes()));
		ClientConnection connection = new ClientConnection(client, reader);
		clients.put(client, connection);
		client.register(selector, SelectionKey.OP_READ);
		log.debug("Client connected {} clients={}", client.getRemoteAddress(), clients.size());
	}

	private void readClient(SelectionKey key) throws Exception {
		SocketChannel client = (SocketChannel) key.channel();
		ClientConnection connection = clients.get(client);

		if (connection == null) {
			return;
		}

		List<RedisCommand> commands = connection.reader().read(client);

		if (commands == null) {
			connection.resetTransaction();
			closeClient(key);
			return;
		}

		for (RedisCommand command : commands) {
			if (command == null) {
				continue;
			}

			if (log.isDebugEnabled()) {
				log.debug("Executing {}", command);
			}

			byte[] response;
			String commandName = command.name().toUpperCase(java.util.Locale.ROOT);

			if ("MULTI".equals(commandName)) {
				response = connection.beginTransaction(command);
			} else if ("EXEC".equals(commandName)) {
				response = connection.executeTransaction(command, commandDispatcher, mutationCoordinator);
			} else if ("DISCARD".equals(commandName)) {
				response = connection.discardTransaction(command);
			} else if (connection.isTransactionActive()) {
				response = connection.queueCommand(command);
			} else {
				response = commandDispatcher.dispatch(command);
			}

			if (response != null && response.length > 0) {
				connection.comm().write(response);
			}
		}
	}

	private void closeClient(SelectionKey key) throws IOException {
		SocketChannel channel = (SocketChannel) key.channel();
		clients.remove(channel);
		key.cancel();

		if (channel.isOpen()) {
			channel.close();
		}

		log.debug("Client disconnected clients={}", clients.size());
	}

	private void closeClientQuietly(SelectionKey key) {
		try {
			closeClient(key);
		} catch (IOException ignored) {
		}
	}

	private void closeAllClients() {
		List<SocketChannel> snapshot = new ArrayList<>(clients.keySet());

		for (SocketChannel channel : snapshot) {
			clients.remove(channel);

			try {
				channel.close();
			} catch (IOException ignored) {
			}
		}

		clients.clear();
	}

	public int port() {
		return boundPort;
	}

	public void stop() {
		lifecycle.requestShutdownAndWait();
		Selector currentSelector = this.selector;

		if (currentSelector != null) {
			currentSelector.wakeup();
		}

		ServerSocketChannel currentServer = this.serverChannel;

		if (currentServer != null) {
			try {
				currentServer.close();
			} catch (IOException ignored) {
			}
		}
	}

	@PreDestroy
	public void shutdown() {
		log.info("Redis server shutdown initiated");
		stop();
		awaitTermination();
		log.info("Redis server shutdown completed");
	}

	public void awaitTermination() {
		executor.shutdown();

		try {
			if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
				executor.shutdownNow();

				if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
					log.warn("Redis event loop did not terminate cleanly");
				}
			}
		} catch (InterruptedException e) {
			executor.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public void run(String @NonNull... args) {
		executor.submit(() -> {
			try {
				start();
			} catch (IOException e) {
				if (!lifecycle.isShuttingDown()) {
					log.error("Redis server failed to start", e);
				}
			} catch (Throwable e) {
				log.error("Redis event loop stopped unexpectedly", e);
			}
		});
	}
}
