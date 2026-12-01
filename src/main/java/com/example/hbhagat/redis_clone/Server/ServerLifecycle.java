package com.example.hbhagat.redis_clone.Server;

import org.springframework.stereotype.Component;

@Component
public final class ServerLifecycle {
	private final Object monitor = new Object();
	private volatile ServerState state = ServerState.WAITING;
	private boolean shutdownRequested = false;

	public boolean isShuttingDown() {
		return state == ServerState.SHUTTING_DOWN;
	}

	public boolean runBatch(Runnable batch) {
		if (!tryEnterBusy()) {
			return false;
		}

		try {
			batch.run();
		} finally {
			finishBusy();
		}

		return true;
	}

	public void requestShutdownAndWait() {
		synchronized (monitor) {
			shutdownRequested = true;
			boolean interrupted = false;

			while (state == ServerState.BUSY) {
				try {
					monitor.wait();
				} catch (InterruptedException e) {
					interrupted = true;
				}
			}

			state = ServerState.SHUTTING_DOWN;

			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	private boolean tryEnterBusy() {
		synchronized (monitor) {
			if (state != ServerState.WAITING) {
				return false;
			}

			state = ServerState.BUSY;

			return true;
		}
	}

	private void finishBusy() {
		synchronized (monitor) {
			state = shutdownRequested ? ServerState.SHUTTING_DOWN : ServerState.WAITING;
			monitor.notifyAll();
		}
	}
}
