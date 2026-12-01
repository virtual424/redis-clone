package com.example.hbhagat.redis_clone.Server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ServerLifecycleTest {
	@Test
	void noBatchRunsAfterShutdown() {
		ServerLifecycle lifecycle = new ServerLifecycle();
		AtomicBoolean ran = new AtomicBoolean();

		assertTrue(lifecycle.runBatch(() -> {}));
		lifecycle.requestShutdownAndWait();

		assertTrue(lifecycle.isShuttingDown());
		assertFalse(lifecycle.runBatch(() -> ran.set(true)));
		assertFalse(ran.get());
	}

	@Test
	void shutdownWaitsForTheRunningBatch() throws Exception {
		ServerLifecycle lifecycle = new ServerLifecycle();
		CountDownLatch batchStarted = new CountDownLatch(1);
		CountDownLatch releaseBatch = new CountDownLatch(1);
		CountDownLatch shutdownDone = new CountDownLatch(1);

		Thread loop = new Thread(() -> lifecycle.runBatch(() -> {
			batchStarted.countDown();
			await(releaseBatch);
		}));
		loop.start();
		assertTrue(batchStarted.await(5, TimeUnit.SECONDS));

		Thread shutdown = new Thread(() -> {
			lifecycle.requestShutdownAndWait();
			shutdownDone.countDown();
		});
		shutdown.start();

		assertFalse(shutdownDone.await(200, TimeUnit.MILLISECONDS), "shutdown must wait for the batch");
		releaseBatch.countDown();
		assertTrue(shutdownDone.await(5, TimeUnit.SECONDS));
		assertTrue(lifecycle.isShuttingDown());
		loop.join();
	}

	@Test
	void interruptDuringShutdownIsKeptForTheCaller() throws Exception {
		ServerLifecycle lifecycle = new ServerLifecycle();
		CountDownLatch batchStarted = new CountDownLatch(1);
		CountDownLatch releaseBatch = new CountDownLatch(1);
		AtomicBoolean interruptedAfterShutdown = new AtomicBoolean();

		Thread loop = new Thread(() -> lifecycle.runBatch(() -> {
			batchStarted.countDown();
			await(releaseBatch);
		}));
		loop.start();
		assertTrue(batchStarted.await(5, TimeUnit.SECONDS));

		Thread shutdown = new Thread(() -> {
			lifecycle.requestShutdownAndWait();
			interruptedAfterShutdown.set(Thread.currentThread().isInterrupted());
		});
		shutdown.start();
		Thread.sleep(100);
		shutdown.interrupt();
		Thread.sleep(100);

		assertTrue(shutdown.isAlive(), "an interrupt must not end the wait early");
		releaseBatch.countDown();
		shutdown.join(5000);
		assertFalse(shutdown.isAlive());
		assertTrue(interruptedAfterShutdown.get());
		loop.join();
	}

	private static void await(CountDownLatch latch) {
		try {
			latch.await(5, TimeUnit.SECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}
}
