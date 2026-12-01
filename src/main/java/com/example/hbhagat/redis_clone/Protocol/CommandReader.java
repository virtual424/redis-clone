package com.example.hbhagat.redis_clone.Protocol;

import com.example.hbhagat.redis_clone.Command.RedisCommand;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class CommandReader {
	public static final int DEFAULT_READ_CHUNK_SIZE = 16 * 1024;
	public static final int DEFAULT_MAX_QUERY_BUFFER_SIZE = 64 * 1024 * 1024;
	private final int readChunkSize;
	private final int maxQueryBufferSize;
	private final ByteBuffer readBuffer;
	private byte[] pending;
	private int pendingLength = 0;

	public CommandReader() {
		this(DEFAULT_READ_CHUNK_SIZE, DEFAULT_MAX_QUERY_BUFFER_SIZE);
	}

	public CommandReader(int readChunkSize, int maxQueryBufferSize) {
		if (readChunkSize <= 0) {
			throw new IllegalArgumentException("readChunkSize must be positive");
		}

		if (maxQueryBufferSize < readChunkSize) {
			throw new IllegalArgumentException("maxQueryBufferSize must be at least readChunkSize");
		}

		this.readChunkSize = readChunkSize;
		this.maxQueryBufferSize = maxQueryBufferSize;
		this.readBuffer = ByteBuffer.allocate(readChunkSize);
		this.pending = new byte[readChunkSize];
	}

	public List<RedisCommand> read(SocketChannel channel) throws IOException {
		readBuffer.clear();
		int bytesRead = channel.read(readBuffer);

		if (bytesRead == -1) {
			return null;
		}

		if (bytesRead == 0) {
			return List.of();
		}

		return accept(readBuffer.array(), bytesRead);
	}

	public List<RedisCommand> accept(byte[] data, int length) throws IOException {
		append(data, length);
		RespDecoder.DecodeResult result = RespDecoder.decodeAvailable(pending, pendingLength);
		discardConsumed(result.consumed());
		List<RedisCommand> commands = new ArrayList<>(result.commands().size());

		for (RespArray array : result.commands()) {
			commands.add(toCommand(array));
		}

		return commands;
	}

	public int pendingBytes() {
		return pendingLength;
	}

	private void append(byte[] data, int length) throws IOException {
		int required = pendingLength + length;

		if (required > maxQueryBufferSize) {
			throw new IOException("Query buffer limit exceeded");
		}

		if (required > pending.length) {
			int newSize = (int) Math.min(maxQueryBufferSize, Math.max(required, pending.length * 2L));
			pending = Arrays.copyOf(pending, newSize);
		}

		System.arraycopy(data, 0, pending, pendingLength, length);
		pendingLength = required;
	}

	private void discardConsumed(int consumed) {
		if (consumed == 0) {
			return;
		}

		int remaining = pendingLength - consumed;
		System.arraycopy(pending, consumed, pending, 0, remaining);
		pendingLength = remaining;

		if (pendingLength == 0 && pending.length > readChunkSize * 4L) {
			pending = new byte[readChunkSize];
		}
	}

	public static RedisCommand toCommand(RespArray array) throws IOException {
		List<RespValue> values = array.values();

		if (values.isEmpty()) {
			throw new IOException("Empty RESP Array");
		}

		RespValue first = values.get(0);

		if (!(first instanceof RespBulkString commandName) || commandName.value() == null) {
			throw new IOException("Command must be Bulk String");
		}

		String name = commandName.utf8().toUpperCase();
		List<RespBulkString> arguments = new ArrayList<>();

		for (int i = 1; i < values.size(); i++) {
			RespValue value = values.get(i);

			if (!(value instanceof RespBulkString bulk) || bulk.value() == null) {
				throw new IOException("Arguments must be Bulk Strings");
			}

			arguments.add(bulk);
		}

		return new RedisCommand(name, arguments);
	}
}
