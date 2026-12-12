import test from "node:test";
import assert from "node:assert/strict";
import { board, item } from "../src/model.js";
import { SharedDocument } from "../src/collaboration/document.js";
import { CollaborationSession } from "../src/collaboration/session.js";
import { encode } from "../src/collaboration/protocol.js";
import { environment, memoryStore, owner } from "./collaboration-helpers.js";

const server = "https://whiteboard-test.puter.work";

const session = (env, store, room) =>
  new CollaborationSession({
    puter: env.sdk(owner),
    server,
    room,
    user: owner,
    store,
    changed() {},
    activity() {},
    status() {},
  });

async function createBoard() {
  const env = environment();
  const b = board("Crash");
  b.items = [item("note", 0, 0, { text: "Hi" })];
  const seed = new SharedDocument();
  seed.commit(b);
  await env.service.call(owner, {
    op: "create",
    room: b.id,
    update: encode(seed.update()),
  });
  seed.destroy();
  return { env, b };
}

test("reopening after a snapshot write uploads every edit shown on the device", async () => {
  const { env, b } = await createBoard();
  const id = b.items[0].id;
  const store = memoryStore(),
    put = store.collaborationPut,
    reopened = memoryStore();
  let writes = Promise.resolve(),
    armed = false;
  store.collaborationPut = (row) =>
    (writes = writes.then(async () => {
      await new Promise((resolve) => setTimeout(resolve, 4));
      await put(row);
      if (armed && row.kind === "snapshot" && !reopened.rows.size)
        for (const [key, value] of store.rows)
          reopened.rows.set(key, structuredClone(value));
    }));
  const tab = session(env, store, b.id);
  const other = session(env, memoryStore(), b.id);
  const typed = "Hiabcdefghijkl";
  try {
    await tab.start();
    tab.scheduleFlush = () => {};
    await other.start();
    const next = other.shared.snapshot(b.id);
    next.title = "Renamed elsewhere";
    await other.commit(next, other.shared.snapshot(b.id));
    await other.flushed();

    armed = true;
    const sync = tab.synchronize();
    for (let n = 3; n <= typed.length; n++)
      tab.shared.text(id, typed.slice(0, n));
    await sync;
    assert.ok(reopened.rows.size, "the snapshot was written");
  } finally {
    tab.close();
    other.close();
  }

  const { doc: before } = await env.service.load(b.id);
  assert.equal(before.snapshot().items[0].text, "Hi");
  before.destroy();
  const again = session(env, reopened, b.id);
  try {
    await again.start();
    await again.flushed();
    await again.synchronize();
    const local = again.shared.snapshot(b.id).items[0].text;
    assert.equal(local, typed);
    const { doc } = await env.service.load(b.id);
    const saved = doc.snapshot().items[0].text;
    doc.destroy();
    assert.equal(saved, local);
    assert.equal(again.pending.size, 0);
  } finally {
    again.close();
  }
});

test("a later successful outbox write cannot cover a failed one", async () => {
  const { env, b } = await createBoard();
  const store = memoryStore(),
    put = store.collaborationPut;
  const tab = session(env, store, b.id);
  try {
    await tab.start();
    const before = [...store.rows.values()].find(
      (row) => row.kind === "snapshot",
    );
    let fail = true;
    store.collaborationPut = async (row) => {
      if (fail && row.kind === "update") {
        fail = false;
        throw Error("Storage full");
      }
      await put(row);
    };
    tab.shared.text(b.items[0].id, "Hia");
    tab.shared.text(b.items[0].id, "Hiab");
    await tab.keepCopy();
    assert.equal(store.rows.get(before.id).update, before.update);
    await tab.flushed();
    const { doc } = await env.service.load(b.id);
    assert.equal(doc.snapshot().items[0].text, "Hiab");
    doc.destroy();
  } finally {
    tab.close();
  }
});
