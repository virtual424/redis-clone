package com.example.hbhagat.redis_clone.Protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class RespDecoderTest {
	private static byte[] bytes(String text) {
		return text.getBytes(StandardCharsets.UTF_8);
	}

	@Test
	void deeplyNestedArrayIsRejectedWithoutRecursion() {
		byte[] attack = bytes("*1\r\n".repeat(100_000));

		IOException error = assertThrows(IOException.class, () -> RespDecoder.decodeAvailable(attack, attack.length));

		assertEquals("Protocol error: expected '$'", error.getMessage());
	}

	@Test
	void onlyBulkStringsAreAcceptedInsideACommand() {
		byte[] integer = bytes("*1\r\n:42\r\n");
		byte[] simple = bytes("+OK\r\n");

		assertThrows(IOException.class, () -> RespDecoder.decodeAvailable(integer, integer.length));
		assertThrows(IOException.class, () -> RespDecoder.decodeAvailable(simple, simple.length));
	}

	@Test
	void incompleteCommandStillWaitsForMoreBytes() throws IOException {
		byte[] partial = bytes("*2\r\n$3\r\nGET\r\n");
		RespDecoder.DecodeResult result = RespDecoder.decodeAvailable(partial, partial.length);

		assertEquals(0, result.commands().size());
		assertEquals(0, result.consumed());
	}
}
