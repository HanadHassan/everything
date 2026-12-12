import test from "node:test";
import assert from "node:assert/strict";
import { board, item } from "../src/model.js";
import { SharedDocument } from "../src/collaboration/document.js";
import { decode, encode, hash } from "../src/collaboration/protocol.js";
import { environment, owner } from "./collaboration-helpers.js";
const instance = async (label, env, puter = env.service.puter, skew = 0) =>
  new (
    await import(`../worker/service.js?instance=checkpoint-${label}`)
  ).BoardService(puter, { now: () => env.now + skew, org: env.service.org });

async function setup(name) {
  const env = environment();
  env.now = Date.parse("2026-03-02T09:00:00Z");
  const A = env.service;
  const b = board(name);
  b.items = [item("note", 0, 0, { text: "Seed" })];
  const doc = new SharedDocument();
  doc.commit(b);
  await A.call(owner, {
    op: "create",
    room: b.id,
    update: encode(doc.update()),
  });
  const edit = async (change, on = doc) => {
    const vector = on.vector(),
      next = on.snapshot();
    change(next);
    on.commit(next);
    const update = on.update(vector);
    return {
      op: "commit",
      room: b.id,
      id: await hash(update),
      update: encode(update),
    };
  };
  const textsOf = (update) => {
    const d = new SharedDocument(decode(update));
    try {
      return d.snapshot().items.map((i) => i.text);
    } finally {
      d.destroy();
    }
  };
  return { env, A, b, doc, edit, textsOf };
}

test("a record visible 20 s late is kept by a checkpoint written from a refreshed copy", async () => {
  const { env, A, b, doc, edit, textsOf } = await setup("Late");
  let hold = true;
  const pending = [];
  const base = A.puter.kv;
  const kvB = {
    ...base,
    set: async (key, value, exp) => {
      if (hold && key.includes(":log:")) return void pending.push([key, value]);
      return base.set(key, value, exp);
    },
  };
  const B = await instance("late-b", env, { ...A.puter, kv: kvB });
  const C = await instance("late-c", env);
  await A.call(owner, { op: "sync", room: b.id });
  env.now += 2000;
  const late = await edit((s) =>
    s.items.push(item("note", 100, 0, { text: "Late" })),
  );
  await B.call(owner, late);
  for (let t = 0; t < 10; t++) {
    env.now += 2000;
    await A.call(owner, { op: "sync", room: b.id, noticed: true });
  }
  hold = false;
  for (const [k, v] of pending) await base.set(k, v);
  for (let t = 0; t < 3; t++) {
    env.now += 2000;
    await A.call(owner, { op: "sync", room: b.id, noticed: true });
  }
  const onA = new SharedDocument(
    decode((await A.call(owner, { op: "sync", room: b.id })).update),
  );
  env.now = Date.parse("2026-03-02T09:03:00Z");
  await A.call(owner, await edit((s) => (s.items[0].text = "Seed v2"), onA));
  env.now += 1000;
  await A.call(owner, { op: "sync", room: b.id, noticed: true });
  env.now += 2000;
  await A.call(owner, { op: "sync", room: b.id, noticed: true });
  assert.ok(env.data.get(`wb:${b.id}:cp`));
  const fresh = textsOf(
    (await C.call(owner, { op: "sync", room: b.id })).update,
  );
  env.now += 60_000;
  await C.call(owner, await edit((s) => (s.items[0].text = "Seed v3"), onA));
  const { versions } = await C.call(owner, { op: "history.list", room: b.id });
  const latest = textsOf(
    (
      await C.call(owner, {
        op: "history.state",
        room: b.id,
        at: versions[0].at,
      })
    ).update,
  );
  assert.deepEqual(
    { load: fresh.sort(), version: latest.sort() },
    { load: ["Late", "Seed v2"], version: ["Late", "Seed v3"] },
  );
  doc.destroy();
});

test("a record from an instance whose clock runs a minute behind is kept by a checkpoint written from a refreshed copy", async () => {
  const { env, A, b, doc, edit, textsOf } = await setup("Slow");
  const slow = await instance("slow-s", env, undefined, -60_000);
  const C = await instance("slow-c", env);
  env.now += 90_000;
  await A.call(owner, { op: "sync", room: b.id });
  env.now += 1000;
  await slow.call(
    owner,
    await edit((s) => s.items.push(item("note", 100, 0, { text: "Late" }))),
  );
  env.now += 1000;
  const told = await A.call(owner, {
    op: "sync",
    room: b.id,
    noticed: true,
  });
  const onA = new SharedDocument(decode(told.update));
  env.now += 70_000;
  await A.call(owner, await edit((s) => (s.items[0].text = "Seed v2"), onA));
  env.now += 1000;
  await A.call(owner, { op: "sync", room: b.id, noticed: true });
  env.now += 2000;
  await A.call(owner, { op: "sync", room: b.id, noticed: true });
  assert.ok(env.data.get(`wb:${b.id}:cp`));
  const fresh = textsOf(
    (await C.call(owner, { op: "sync", room: b.id })).update,
  );
  assert.deepEqual(fresh.sort(), ["Late", "Seed v2"]);
  doc.destroy();
});
