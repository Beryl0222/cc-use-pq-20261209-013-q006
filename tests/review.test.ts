import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { jointExposure, union } from "../src/analysis/exposure.js";
import { explain, loadNight, reviewNight } from "../src/ledger/night.js";
import { canonical, inspectEvidence, makeEdition, verifyEdition, writeNew } from "../src/ledger/issue.js";
import { frameBytes } from "../src/wire/frames.js";
import { StationCapture } from "../src/station/ingest.js";
import { capture, close, encode, epoch, open, plan, sky, standard, streak, sync } from "./support.js";

test("direction across north and calibrated time agree across two stations", () => {
  const a = capture("Pine", standard("Pine", 2000, 359));
  const b = capture("Bluff", standard("Bluff", 2012, 1));
  const west = capture("West", standard("West", 2001, 359));
  const review = reviewNight(plan(), [west, b, a]);
  assert.equal(review.status, "ready");
  assert.deepEqual(review.counts, { eligible: 3, held: 0, confirmed: 1, isolated: 1, needsReview: 0 });
  const joint = review.groups.find(row => row.state === "confirmed")!;
  assert.deepEqual(joint.members, ["Bluff:3", "Pine:3"]);
  assert.equal(joint.links[0].centerGapMs, 12);
  assert.ok(joint.links[0].angleDeg < 2);
  assert.equal(review.groups.find(row => row.state === "isolated")!.members[0], "West:3");
  assert.deepEqual(review, reviewNight(plan(), [a, b, west]));
});

test("do not choose between two viable observations from the same station", () => {
  const a = capture("Pine", encode(open(), sync(1, 0), sky(2, 0, 10000),
    streak(3, 2000, "first"), streak(4, 2020, "second"), sync(5, 10000), close(6)));
  const b = capture("Bluff", standard("Bluff", 2010, 1));
  const report = reviewNight(plan(), [a, b]);
  const [group] = report.groups;
  assert.equal(group.state, "needs_review");
  assert.equal(group.reason, "competing_sightings");
  assert.deepEqual(group.members, ["Bluff:3", "Pine:3", "Pine:4"]);
  assert.equal(group.links.length, 2);
  assert.equal(report.counts.confirmed, 0);
});

test("overlapping uncertainties cannot become definite time matches", () => {
  const a = capture("Pine", standard("Pine", 2000));
  const b = capture("Bluff", standard("Bluff", 2058));
  const maybe = reviewNight(plan(), [a, b]).groups[0];
  assert.equal(maybe.links[0].certainty, "time_uncertain");
  assert.equal(maybe.reason, "uncertain_links");
  const outside = capture("Bluff", standard("Bluff", 2080));
  const farApart = reviewNight(plan(), [a, outside]);
  assert.equal(farApart.counts.isolated, 2);
  assert.equal(farApart.counts.needsReview, 0);
});

test("transitive links without a third direct match remain under review", () => {
  const base = plan();
  const all = plan({ stations: base.stations.map(s => ({ ...s, region: "east" })) });
  const captures = [
    capture("Pine", standard("Pine", 2000), 1, all),
    capture("Bluff", standard("Bluff", 2045), 2, all),
    capture("West", standard("West", 2090), 3, all),
  ];
  const report = reviewNight(all, captures);
  assert.equal(report.groups.length, 1);
  assert.equal(report.groups[0].links.length, 2);
  assert.equal(report.groups[0].reason, "incomplete_links");
});

test("two copies of one delivery fill each other's damaged frames", () => {
  const night = plan();
  const whole = standard("Pine");
  const syncTail = encode(sync(4, 10000), close(5));
  const streakFrame = frameBytes(4, streak(3, 2000));
  const streakStart = whole.length - syncTail.length - streakFrame.length;
  // Copy A: the streak frame's CRC is damaged, everything else reads.
  const broken = Buffer.from(streakFrame);
  broken.writeUInt32BE((broken.readUInt32BE(broken.length - 5) ^ 1) >>> 0, broken.length - 5);
  const front = Buffer.concat([whole.subarray(0, streakStart), broken, whole.subarray(streakStart + streakFrame.length)]);
  // Copy B: readable through the streak, cut before the closing frame.
  const back = whole.subarray(0, streakStart + streakFrame.length);
  const stream = new StationCapture("Pine", night);
  stream.pushCopy("front", front);
  stream.pushCopy("back", back);
  const merged = stream.finish();
  assert.equal(merged.sameDelivery, true);
  assert.equal(merged.complete, true);
  assert.deepEqual(merged.accepted.map(entry => entry.record.seq), [1, 2, 3, 4, 5]);
  // The streak byte range is the one the readable copy supplied.
  assert.equal(merged.accepted[2].evidence.source, "back");
  // Frame spans start on the delimiter shared with the previous frame; that
  // byte is one before the frame body the encoder emits.
  assert.equal(merged.accepted[2].evidence.span.from, streakStart);
  const report = reviewNight(night, [merged, capture("Bluff", standard("Bluff", 2013, 1)), capture("West", standard("West"))]);
  assert.equal(report.status, "ready");
  assert.equal(report.counts.confirmed, 1);
  // Read order cannot pick the winner: naming copies the other way around
  // yields the same delivery and the same evidence.
  const swapped = new StationCapture("Pine", night);
  swapped.pushCopy("b", back);
  swapped.pushCopy("a", front);
  const other = swapped.finish();
  assert.equal(other.complete, true);
  assert.deepEqual(
    other.accepted.map(entry => entry.evidence.span),
    merged.accepted.map(entry => entry.evidence.span),
  );
});

test("copies that disagree at one sequence never pick a winner by order", () => {
  const night = plan();
  const first = standard("Pine");
  // Same delivery, but the streak payload differs while both CRCs are intact.
  const second = encode(
    open(), sync(1, 0), sky(2, 0, 10000), streak(3, 2000, "other"),
    sync(4, 10000), close(5),
  );
  const stream = new StationCapture("Pine", night);
  stream.pushCopy("a", first);
  stream.pushCopy("b", second);
  const merged = stream.finish();
  assert.equal(merged.complete, false);
  assert.equal(merged.accepted.some(entry => entry.record.seq === 3), false);
  assert.ok(merged.faults.some(fault => fault.code === "copy_conflict" && fault.seq === 3));
  // Reversing the copies cannot change the outcome.
  const swapped = new StationCapture("Pine", night);
  swapped.pushCopy("b", second);
  swapped.pushCopy("a", first);
  assert.deepEqual(swapped.finish().accepted, merged.accepted);
});

test("headerless or differently identified copies are never forced together", () => {
  const night = plan();
  const headless = standard("Pine").subarray(frameBytes(1, open()).length - 1);
  const stream = new StationCapture("Pine", night);
  stream.pushCopy("a", standard("Pine"));
  stream.pushCopy("b", headless);
  const merged = stream.finish();
  assert.equal(merged.sameDelivery, false);
  assert.equal(merged.complete, false);
  assert.deepEqual(merged.accepted, []);
  assert.ok(merged.faults.some(fault => fault.code === "copy_unconfirmed"));
  // A copy that belongs to another station is refused by schema first; a copy
  // of this station but another device is merged only if its header agrees.
  const foreign = new StationCapture("Pine", night);
  foreign.pushCopy("a", standard("Pine"));
  foreign.pushCopy("b", standard("Bluff"));
  const mismatch = foreign.finish();
  assert.equal(mismatch.sameDelivery, false);
  assert.equal(mismatch.complete, false);
  assert.deepEqual(mismatch.accepted, []);
  const review = reviewNight(night, [mismatch]);
  assert.equal(review.status, "partial");
  assert.throws(() => makeEdition(night, review), /all complete/);
});

test("half of a frame in one copy does not erase a gap the other copy cannot fill", () => {
  const night = plan();
  const whole = standard("Pine");
  const tail = encode(sync(4, 10000), close(5));
  const streakStart = whole.length - tail.length - frameBytes(4, streak(3, 2000)).length + 1;
  // One copy ends inside the streak's opening delimiter; the other lost the
  // streak to a checksum fault. Nothing supplies sequence 3.
  const half = whole.subarray(0, streakStart + 2);
  const other = Buffer.concat([
    whole.subarray(0, streakStart - 1),
    Buffer.from([0x7e, 1, 4, 0, 0x70]),
    whole.subarray(streakStart + frameBytes(4, streak(3, 2000)).length - 1),
  ]);
  const stream = new StationCapture("Pine", night);
  stream.pushCopy("a", half);
  stream.pushCopy("b", other);
  const merged = stream.finish();
  assert.equal(merged.complete, false);
  assert.equal(merged.accepted.some(entry => entry.record.seq === 3), false);
  assert.ok(merged.faults.some(fault => fault.code === "sequence_gap" && fault.seq === 3));
});

test("refuse an issue when a station is absent or has a damaged final record", () => {
  const night = plan();
  const a = capture("Pine", standard("Pine"));
  const b = capture("Bluff", standard("Bluff"));
  const missing = reviewNight(night, [a, b]);
  assert.deepEqual(missing.absentStations, ["West"]);
  assert.throws(() => makeEdition(night, missing), /all complete/);
  const uncertain = reviewNight(night, [a, b, capture("West", standard("West").subarray(0, -3))]);
  assert.deepEqual(uncertain.absentStations, []);
  assert.equal(uncertain.sources.find(row => row.station === "West")!.complete, false);
  assert.equal(uncertain.screens.find(row => row.station === "West")!.sightings[0].state, "incomplete_capture");
  assert.throws(() => makeEdition(night, uncertain), /all complete/);
});

test("regional joint exposure counts overlapping coverage once and respects exact touching", () => {
  const stats = jointExposure([
    { station: "A", region: "ridge", status: "measured", exposureMs: 10, measures: [{ fromMs: 0, untilMs: 10 }] },
    { station: "B", region: "ridge", status: "measured", exposureMs: 10, measures: [{ fromMs: 2, untilMs: 12 }] },
    { station: "C", region: "ridge", status: "measured", exposureMs: 9, measures: [{ fromMs: 5, untilMs: 14 }] },
    { station: "D", region: "sea", status: "measured", exposureMs: 20, measures: [{ fromMs: 0, untilMs: 20 }] },
  ]);
  assert.deepEqual(stats[0].periods, [
    { fromMs: 2, untilMs: 5, stations: ["A", "B"] },
    { fromMs: 5, untilMs: 10, stations: ["A", "B", "C"] },
    { fromMs: 10, untilMs: 12, stations: ["B", "C"] },
  ]);
  assert.equal(stats[0].jointMs, 10);
  assert.equal(stats[1].jointMs, 0);
  const inputs = [{ fromMs: 4, untilMs: 6 }, { fromMs: 0, untilMs: 4 }, { fromMs: 10, untilMs: 11 }];
  assert.deepEqual(union(inputs), [{ fromMs: 0, untilMs: 6 }, { fromMs: 10, untilMs: 11 }]);
  assert.deepEqual(inputs[1], { fromMs: 0, untilMs: 4 });
});

test("contradictory conditions remove only the overlap from licensed coverage", () => {
  const bytes = encode(open(), sync(1, 0), sky(2, 0, 10000),
    sky(3, 2000, 3000, 99), streak(4, 2500), sync(5, 10000), close(6));
  const report = reviewNight(plan(), [capture("Pine", bytes)]);
  const coverage = report.exposure.stations[0];
  assert.equal(report.screens[0].sightings[0].state, "sky_overlap");
  assert.deepEqual(coverage.measures, [
    { fromMs: epoch + 100, untilMs: epoch + 1995 },
    { fromMs: epoch + 3005, untilMs: epoch + 9996 },
  ]);
  assert.equal(coverage.exposureMs, 8886);
});

test("overlapping clear reports do not invent gaps when watch coverage is continuous", () => {
  const bytes = encode(open(), sync(1, 0), sky(2, 0, 10000),
    sky(3, 2000, 3000), streak(4, 2500), sync(5, 10000), close(6));
  const report = reviewNight(plan(), [capture("Pine", bytes)]);
  assert.equal(report.screens[0].sightings[0].state, "eligible");
  assert.deepEqual(report.exposure.stations[0].measures, [
    { fromMs: epoch + 100, untilMs: epoch + 9996 },
  ]);
});

test("canonical editions remain tied to raw inputs and recomputed group membership", () => {
  const night = plan();
  const pine = standard("Pine");
  const b = capture("Bluff", standard("Bluff", 2013, 1));
  const west = capture("West", standard("West"));
  const review = reviewNight(night, [capture("Pine", pine), b, west]);
  const edition = makeEdition(night, review);
  assert.deepEqual(verifyEdition(edition, night, review), { verified: true, reasons: [] });
  const changed = reviewNight(night, [capture("Pine", standard("Pine", 2999)), b, west]);
  const result = verifyEdition(edition, night, changed);
  assert.equal(result.verified, false);
  assert.ok(result.reasons.includes("confirmed"));
  assert.ok(result.reasons.includes("sources"));
  assert.ok(verifyEdition({ ...edition, digest: "0" }, night, review).reasons.includes("edition_digest"));
  assert.equal(canonical({ zip: 2, a: [2, true] }), '{"a":[2,true],"zip":2}');
});

test("explanations bind original frames by source and byte hash", async () => {
  const directory = await mkdtemp(join(tmpdir(), "streak-evidence-"));
  try {
    const bytes = standard("Pine");
    const path = join(directory, "pine.wire");
    await writeFile(path, bytes);
    const sources = [{ station: "Pine", path }];
    const review = await loadNight(plan(), sources, 1);
    const why = explain(review, "Pine:3");
    assert.equal(why.group?.state, "isolated");
    assert.equal(why.evidence.length, 4);
    const ref = why.sighting.evidence.streak;
    assert.equal(await inspectEvidence(ref, sources), bytes.subarray(ref.span.from, ref.span.to).toString("hex"));
    assert.throws(() => explain(review, "Pine:17"), /not found/);
    await writeFile(path, Buffer.alloc(bytes.length, 32));
    await assert.rejects(inspectEvidence(ref, sources), /no longer match/);
    await assert.rejects(inspectEvidence(ref, [{ ...sources[0], station: "Bluff" }]), /not available/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("output paths are published once even when two operators race", async () => {
  const directory = await mkdtemp(join(tmpdir(), "streak-publish-"));
  try {
    const outfile = join(directory, "edition.json");
    const results = await Promise.allSettled([writeNew(outfile, "first"), writeNew(outfile, "second")]);
    assert.equal(results.filter(row => row.status === "fulfilled").length, 1);
    const winner = results[0].status === "fulfilled" ? "first" : "second";
    assert.equal(await readFile(outfile, "utf8"), winner);
    await assert.rejects(writeNew(outfile, "replacement"), /EEXIST/);
    assert.equal(await readFile(outfile, "utf8"), winner);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
