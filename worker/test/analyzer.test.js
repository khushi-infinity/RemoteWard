import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { Readable } from 'node:stream';
import { analyzeStream } from '../src/analyzer.js';

function stream(text) {
  return Readable.from([Buffer.from(text, 'utf8')]);
}

test('analyses text: bytes, lines, words, top words and checksum', async () => {
  const text = 'Hello world\nhello pipeline\nremote ward pipeline\n';
  const result = await analyzeStream(stream(text));

  assert.equal(result.contentKind, 'text');
  assert.equal(result.bytes, Buffer.byteLength(text));
  assert.equal(result.sha256, createHash('sha256').update(text).digest('hex'));
  assert.equal(result.text.lines, 3);
  assert.equal(result.text.words, 7);
  assert.equal(result.text.uniqueWords, 5);
  assert.deepEqual(result.text.topWords.slice(0, 2), [
    { word: 'hello', count: 2 },
    { word: 'pipeline', count: 2 },
  ]);
});

test('counts words split across chunk boundaries exactly once', async () => {
  const chunks = ['alpha bet', 'a gamma\n', 'delta'];
  const result = await analyzeStream(Readable.from(chunks.map((chunk) => Buffer.from(chunk))));

  assert.equal(result.text.words, 4);
  // "alpha beta gamma\ndelta" has one newline plus a final unterminated line.
  assert.equal(result.text.lines, 2);
  const words = Object.fromEntries(result.text.topWords.map(({ word, count }) => [word, count]));
  assert.deepEqual(words, { alpha: 1, beta: 1, gamma: 1, delta: 1 });
});

test('handles an empty object without dividing by zero', async () => {
  const result = await analyzeStream(Readable.from([]));
  assert.equal(result.bytes, 0);
  assert.equal(result.text.lines, 0);
  assert.equal(result.text.words, 0);
  assert.deepEqual(result.text.topWords, []);
});

test('flags binary payloads and omits text statistics', async () => {
  const result = await analyzeStream(Readable.from([Buffer.from([0x00, 0x01, 0x02, 0xff, 0x00, 0x03])]));
  assert.equal(result.contentKind, 'binary');
  assert.equal(result.text, null);
  assert.equal(result.bytes, 6);
});

test('respects the topWords limit', async () => {
  const text = 'one two three four five six seven eight nine ten eleven twelve';
  const result = await analyzeStream(stream(text), { topWords: 3 });
  assert.equal(result.text.topWords.length, 3);
  assert.equal(result.text.uniqueWords, 12);
});
