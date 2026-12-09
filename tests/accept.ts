import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { frameBytes } from "../src/wire/frames.js";

const cli = fileURLToPath(new URL("../src/cli.js", import.meta.url));
const scratch = await mkdtemp(join(tmpdir(), "night-streak-accept-"));

function execute(...args: string[]) {
  const result = spawnSync(process.execPath, [cli, ...args], { encoding: "utf8" });
  if (result.error) {
    throw result.error;
  }
  return result;
}

function okay(...args: string[]) {
  const result = execute(...args);
  assert.equal(result.status, 0, result.stderr);
  return JSON.parse(result.stdout);
}

try {
  const plan = ["--plan", "samples/night.json"];
  const captures = ["Pine", "Bluff", "West"].map(station => {
    const path = join(scratch, station + ".wire");
    const encoded = okay("encode", "--entries", "samples/" + station.toLowerCase() + ".json", "--out", path);
    assert.ok(encoded.bytes > 100);
    return { station, path };
  });
  const inputs = captures.flatMap(({ station, path }) => ["--capture", station + "=" + path]);
  const detailed = okay("review", ...plan, ...inputs, "--chunk", "1");
  assert.equal(detailed.status, "ready");
  assert.equal(detailed.counts.confirmed, 1);
  assert.equal(detailed.counts.isolated, 1);
  assert.equal(detailed.exposure.regions.find((r: { region: string }) => r.region === "ridge").jointMs, 9896);
  const group = detailed.groups.find((r: { state: string }) => r.state === "confirmed");
  assert.deepEqual(group.members, ["Bluff:3", "Pine:3"]);
  assert.equal(group.links[0].centerGapMs, 13);
  assert.equal(okay("compare", ...plan, ...inputs, "--widths", "1,2,31,4096").same, true);
  const clarity = okay("explain", ...plan, ...inputs, "--id", "Pine:3");
  assert.equal(clarity.group.id, group.id);
  assert.equal(clarity.bytes.length, 4);
  assert.ok(clarity.bytes.every((item: { hex: string }) => item.hex.startsWith("7e") && item.hex.endsWith("7e")));

  const edition = join(scratch, "edition.json");
  assert.equal(okay("issue", ...plan, ...inputs, "--out", edition).confirmed, 1);
  assert.equal(okay("verify", ...plan, ...inputs, "--edition", edition, "--chunk", "3").verified, true);
  const original = await readFile(edition, "utf8");
  const duplicateIssue = execute("issue", ...plan, ...inputs, "--out", edition);
  assert.equal(duplicateIssue.status, 2);
  assert.match(duplicateIssue.stderr, /EEXIST/);
  assert.equal(await readFile(edition, "utf8"), original);
  const tampered = JSON.parse(original);
  tampered.confirmed[0].members = ["Pine:3"];
  const edited = join(scratch, "edited.json");
  await writeFile(edited, JSON.stringify(tampered));
  const failed = execute("verify", ...plan, ...inputs, "--edition", edited);
  assert.equal(failed.status, 3);
  assert.ok(JSON.parse(failed.stdout).reasons.includes("confirmed"));

  // A truncated tail is still a partial night; a second copy of the same
  // delivery is a separate file and must be supplied explicitly.
  const originalCapture = await readFile(captures[1].path);
  await writeFile(captures[1].path, originalCapture.subarray(0, -2));
  const provisional = okay("review", ...plan, ...inputs, "--chunk", "2");
  assert.equal(provisional.status, "partial");
  assert.equal(provisional.counts.confirmed, 0);
  assert.ok(provisional.diagnostics.some((d: { faults: { code: string }[] }) =>
    d.faults.some(f => f.code === "truncated"),
  ));
  assert.equal(execute("issue", ...plan, ...inputs, "--out", join(scratch, "partial.json")).status, 2);

  // The undamaged Bluff bytes were read before the truncation above.
  const whole = originalCapture;
  // Copy A: everything except the streak's payload, whose CRC is flipped.
  // Copy B: the same delivery cut off right after the streak's closing flag.
  // Neither copy can carry the whole night alone.
  const streakFrame = frameBytes(4, {
    type: "streak", seq: 3, tick: 2013, event: "arc", azimuth: 1,
    elevation: 30, pixels: 40, magnitude: 1.4,
  });
  // The trailing sync and close each reuse the previous frame's closing flag as
  // their opening delimiter, so the streak ends where the tail begins.
  const tail = Buffer.concat([
    frameBytes(2, { type: "sync", seq: 4, tick: 10000, utcMs: 1800000010000, errorMs: 4 }),
    frameBytes(5, { type: "close", seq: 5, tick: 10000 }),
  ]);
  const streakStart = whole.length - tail.length - streakFrame.length;
  const brokenStreak = Buffer.from(streakFrame);
  brokenStreak.writeUInt32BE((brokenStreak.readUInt32BE(brokenStreak.length - 5) ^ 1) >>> 0, brokenStreak.length - 5);
  const front = Buffer.concat([whole.subarray(0, streakStart), brokenStreak, whole.subarray(streakStart + streakFrame.length)]);
  const back = whole.subarray(0, streakStart + streakFrame.length);
  const frontCopy = join(scratch, "bluff-front.wire");
  const backCopy = join(scratch, "bluff-back.wire");
  await writeFile(frontCopy, front);
  await writeFile(backCopy, back);
  const paired = [
    ...captures.filter(row => row.station !== "Bluff").flatMap(({ station, path }) => ["--capture", station + "=" + path]),
    "--capture", "Bluff=" + frontCopy, "--capture", "Bluff=" + backCopy,
  ];
  const merged = okay("review", ...plan, ...paired, "--chunk", "3");

  assert.equal(merged.status, "ready");
  assert.equal(merged.counts.confirmed, 1);
  const bluffSource = merged.sources.find((row: { station: string }) => row.station === "Bluff");
  assert.equal(bluffSource.copies.length, 2);
  assert.equal(bluffSource.copies.every((copy: { complete: boolean }) => copy.complete === false), true);
  const mergedEvidence = okay("explain", ...plan, ...paired, "--id", "Bluff:3");
  const streakRef = mergedEvidence.sighting.evidence.streak;
  assert.equal(streakRef.source, backCopy);
  assert.equal(streakRef.span.from, streakStart);
  assert.equal(streakRef.span.sha256, (await import("../src/wire/frames.js")).sha256(streakFrame));
  assert.equal(mergedEvidence.bytes.length, 4);
  assert.equal(okay("compare", ...plan, ...paired, "--widths", "1,7,4096").same, true);
  assert.equal(execute("issue", ...plan, ...paired, "--out", join(scratch, "merged.json")).status, 0);
  console.log("跨块成帧、可见时窗、跨站往来、原字节回查、清单验真、损坏尾段拦截及同件副本互补通过");
} finally {
  await rm(scratch, { recursive: true, force: true });
}
