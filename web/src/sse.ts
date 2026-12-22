/**
 * Fetch-based Resumable SSE client supporting Authorization Bearer headers
 * and gapless Last-Event-ID reconnects against Koda Core (`02 · Redis Streams + SSE`).
 */

export interface SseFrame {
  id: string | null;
  event: string;
  data: string;
}

export interface StreamOptions {
  url: string;
  token: string;
  lastEventId?: string | null;
  signal: AbortSignal;
  reconnect?: boolean;
  onFrame: (frame: SseFrame) => void;
  onStatus?: (status: "connecting" | "connected" | "reconnecting" | "closed") => void;
  onError?: (err: Error) => void;
}

export async function consumeResumableSse(options: StreamOptions): Promise<void> {
  let cursor = options.lastEventId ?? null;
  let attempt = 0;

  while (!options.signal.aborted) {
    options.onStatus?.(attempt === 0 ? "connecting" : "reconnecting");
    const headers: Record<string, string> = {
      Accept: "text/event-stream",
    };
    if (options.token) {
      headers["Authorization"] = `Bearer ${options.token}`;
    }
    if (cursor) {
      headers["Last-Event-ID"] = cursor;
    }

    try {
      const response = await fetch(options.url, {
        method: "GET",
        headers,
        signal: options.signal,
      });

      if (!response.ok) {
        throw new Error(`SSE HTTP ${response.status}`);
      }
      if (!response.body) {
        throw new Error("SSE response body missing");
      }

      attempt = 0;
      options.onStatus?.("connected");

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";

      while (!options.signal.aborted) {
        const { value, done } = await reader.read();
        if (done) {
          break;
        }
        buffer += decoder.decode(value, { stream: true });

        let boundary = buffer.indexOf("\n\n");
        while (boundary !== -1) {
          const rawBlock = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);
          const frame = parseSseBlock(rawBlock);
          if (frame) {
            if (frame.id) {
              cursor = frame.id;
            }
            options.onFrame(frame);
          }
          boundary = buffer.indexOf("\n\n");
        }
      }

      if (!options.reconnect) {
        options.onStatus?.("closed");
        return;
      }
    } catch (err) {
      if (options.signal.aborted) {
        options.onStatus?.("closed");
        return;
      }
      const error = err instanceof Error ? err : new Error(String(err));
      options.onError?.(error);
      if (!options.reconnect) {
        options.onStatus?.("closed");
        return;
      }
    }

    attempt += 1;
    const delayMs = Math.min(1000 * 2 ** Math.min(attempt, 4), 15000);
    await sleep(delayMs, options.signal);
  }
  options.onStatus?.("closed");
}

function parseSseBlock(block: string): SseFrame | null {
  const lines = block.split(/\r?\n/);
  let id: string | null = null;
  let event = "message";
  const dataLines: string[] = [];

  for (const line of lines) {
    if (!line || line.startsWith(":")) {
      continue;
    }
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    if (field === "id") {
      id = value;
    } else if (field === "event") {
      event = value;
    } else if (field === "data") {
      dataLines.push(value);
    }
  }

  if (dataLines.length === 0) {
    return null;
  }
  return { id, event, data: dataLines.join("\n") };
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = window.setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        window.clearTimeout(timer);
        resolve();
      },
      { once: true }
    );
  });
}
