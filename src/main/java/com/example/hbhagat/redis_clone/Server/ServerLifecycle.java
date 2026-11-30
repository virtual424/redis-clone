package com.example.hbhagat.redis_clone.Server;

import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;

@Component
public final class ServerLifecycle {
	private final Object monitor = new Object();
	private volatile ServerState state = ServerState.WAITING;
	private boolean shutdownRequested = false;

	public ServerState state() {
		return state;
	}

	public boolean isWaiting() {
		return state == ServerState.WAITING;
	}

	public boolean isBusy() {
		return state == ServerState.BUSY;
	}

	public boolean isShuttingDown() {
		return state == ServerState.SHUTTING_DOWN;
	}

	public boolean tryEnterBusy() {
		synchronized (monitor) {
			if (state != ServerState.WAITING) {
				return false;
			}

			if (shutdownRequested) {
				state = ServerState.SHUTTING_DOWN;
				monitor.notifyAll();
				return false;
			}

			state = ServerState.BUSY;
			return true;
		}
	}

	public void finishBusy() {
		synchronized (monitor) {
			if (state != ServerState.BUSY) {
				return;
			}

			if (shutdownRequested) {
				state = ServerState.SHUTTING_DOWN;
			} else {
				state = ServerState.WAITING;
			}

			monitor.notifyAll();
		}
	}

	public void requestShutdownAndWait() {
		synchronized (monitor) {
			shutdownRequested = true;

			if (state == ServerState.WAITING) {
				state = ServerState.SHUTTING_DOWN;
				monitor.notifyAll();
				return;
			}

			while (state == ServerState.BUSY) {
				try {
					monitor.wait();
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}

			if (state != ServerState.SHUTTING_DOWN) {
				state = ServerState.SHUTTING_DOWN;
			}

			monitor.notifyAll();
		}
	}

	public boolean shouldStop() {
		synchronized (monitor) {
			return state == ServerState.SHUTTING_DOWN || shutdownRequested;
		}
	}
}
