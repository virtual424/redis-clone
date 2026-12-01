package com.example.hbhagat.redis_clone.Server;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

public record FileDescriptorCommunication(SocketChannel channel) {
	public void write(byte[] data) throws IOException {
		ByteBuffer buffer = ByteBuffer.wrap(data);

		while (buffer.hasRemaining()) {
			channel.write(buffer);
		}
	}
}
