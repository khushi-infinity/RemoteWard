import { createHash } from 'node:crypto';
import { StringDecoder } from 'node:string_decoder';

/**
 * Streaming analyser.
 *
 * The object body is consumed chunk by chunk: only a sha256 hasher, scalar
 * counters and a bounded word-frequency map are kept in memory. That means a
 * 2 GB upload costs the same memory as a 2 KB one, and the worker can process
 * more messages concurrently on a small pod.
 */

export const MAX_TRACKED_WORDS = 50_000;
const BINARY_RATIO_THRESHOLD = 0.15;

function normalizeWord(token) {
  return token.toLowerCase().replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, '');
}

export async function analyzeStream(stream, { topWords = 10, maxTrackedWords = MAX_TRACKED_WORDS } = {}) {
  if (!stream || typeof stream[Symbol.asyncIterator] !== 'function') {
    throw new Error('analyzeStream expects a readable stream');
  }

  const hash = createHash('sha256');
  const decoder = new StringDecoder('utf8');
  const counts = new Map();

  let bytes = 0;
  let binaryBytes = 0;
  let newlines = 0;
  let characters = 0;
  let wordCount = 0;
  let lastByte = null;
  let pending = '';
  let truncated = false;

  const addWord = (token) => {
    const word = normalizeWord(token);
    if (!word) return;
    wordCount += 1;
    const existing = counts.get(word);
    if (existing !== undefined) {
      counts.set(word, existing + 1);
    } else if (counts.size < maxTrackedWords) {
      counts.set(word, 1);
    } else {
      truncated = true;
    }
  };

  const handleText = (text) => {
    characters += text.length;
    const parts = text.split(/\s+/);
    if (pending) {
      parts[0] = pending + parts[0];
      pending = '';
    }
    // The trailing token may continue in the next chunk, so hold it back.
    const tail = parts.pop() ?? '';
    pending = tail;
    for (const part of parts) addWord(part);
  };

  for await (const chunk of stream) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    bytes += buffer.length;
    hash.update(buffer);

    for (const byte of buffer) {
      if (byte === 0x0a) newlines += 1;
      // Count control characters (excluding tab/newline/CR/FF/VT) as binary.
      if (byte < 0x09 || (byte > 0x0d && byte < 0x20) || byte === 0x7f) binaryBytes += 1;
    }

    const text = decoder.write(buffer);
    if (text) handleText(text);
    if (buffer.length > 0) lastByte = buffer[buffer.length - 1];
  }

  const decodedTail = decoder.end();
  if (decodedTail) handleText(decodedTail);
  if (pending) addWord(pending);

  const binaryRatio = bytes === 0 ? 0 : binaryBytes / bytes;
  const contentKind = binaryRatio > BINARY_RATIO_THRESHOLD ? 'binary' : 'text';
  const lines = bytes === 0 ? 0 : newlines + (lastByte === 0x0a ? 0 : 1);

  const sorted = [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, topWords)
    .map(([word, count]) => ({ word, count }));

  return {
    bytes,
    sha256: hash.digest('hex'),
    contentKind,
    text:
      contentKind === 'text'
        ? {
            characters,
            lines,
            words: wordCount,
            uniqueWords: counts.size,
            uniqueWordsTruncated: truncated,
            topWords: sorted,
          }
        : null,
  };
}
