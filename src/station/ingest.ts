import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { FrameReader, type Span, type WireEvent } from "../wire/frames.js";
import { parseRecord, type CaptureEntry, type CaptureRecord, type NightPlan } from "./schema.js";

export interface CaptureFault {
  code: string;
  span?: Span;
  seq?: number;
  /** Which physical copy of the station delivery produced the fault. */
  source?: string;
  message?: string;
}

export interface Evidence {
  /** The station delivery this frame belongs to. */
  station: string;
  /** Which physical copy of that delivery supplied the frame. */
  source: string;
  span: Span;
}

export interface OpenRecord {
  station: string;
  night: string;
  device: string;
}

export interface Entry<T extends CaptureEntry = CaptureEntry> {
  record: T;
  evidence: Evidence;
}

export interface CopySummary {
  source: string;
  bytes: number;
  digest: string;
  closeSeq: number | null;
  /** True only when this copy alone carries a contiguous, sealed delivery. */
  complete: boolean;
  repeats: number;
  faults: CaptureFault[];
}

export interface Capture {
  station: string;
  device: string | null;
  bytes: number;
  digest: string;
  closeSeq: number | null;
  /**
   * True only when the delivery can be reconstructed from its copies as a
   * contiguous, sealed sequence without unresolved disagreements.
   */
  complete: boolean;
  /** True when every supplied copy names the same device and night. */
  sameDelivery: boolean;
  accepted: Entry[];
  repeats: number;
  faults: CaptureFault[];
  copies: CopySummary[];
}

const MAX_CAPTURE_BYTES = 128 * 1024 * 1024;
const MAX_CAPTURE_EVENTS = 100_000;

interface CopyResult {
  source: string;
  opened: OpenRecord | undefined;
  closeSeq: number | null;
  bytes: number;
  digest: string;
  repeats: number;
  faults: CaptureFault[];
  accepted: Map<number, Entry>;
  conflicts: Set<number>;
}

function recordKey(record: CaptureEntry): string {
  return JSON.stringify(record);
}

/**
 * One physical file for a station. It keeps the strict per-copy rules (resends,
 * same-sequence disagreements, ordering, closing) and remembers every original
 * span. Copies are combined only by [StationCapture].
 */
class CaptureCopy {
  private opened: OpenRecord | undefined;
  private closeSeq: number | null = null;
  private highestSeq = 0;
  private furthestTick = 0;
  private repeats = 0;
  private readonly accepted = new Map<number, Entry>();
  private readonly conflicts = new Set<number>();
  private readonly faults: CaptureFault[] = [];
  private readonly frameReader: FrameReader;
  private readonly inputHash = createHash("sha256");
  private bytes = 0;
  private eventCount = 0;
  private result: CopyResult | undefined;

  constructor(
    readonly source: string,
    private readonly expectedStation: string,
    private readonly plan: NightPlan,
  ) {
    this.frameReader = new FrameReader(event => this.receive(event));
  }

  private note(fault: CaptureFault): void {
    this.faults.push(fault);
  }

  private receive(event: WireEvent): void {
    if (++this.eventCount > MAX_CAPTURE_EVENTS) {
      throw new Error("capture has too many records or faults");
    }
    if (event.type === "fault") {
      this.note({ code: event.code, span: event.span });
      return;
    }
    let record: CaptureRecord;
    try {
      record = parseRecord(event.kind, event.value);
    } catch (error) {
      this.note({ code: "schema", message: (error as Error).message, span: event.span });
      return;
    }
    if (record.type === "open") {
      this.open(record, event.span);
      return;
    }
    if (!this.opened) {
      this.note({ code: "missing_open", span: event.span, seq: record.seq });
      return;
    }
    this.append(record, event.span);
  }

  private open(record: OpenRecord, span: Span): void {
    if (this.opened) {
      this.note({ code: "unexpected_open", span });
    } else if (record.station !== this.expectedStation || record.night !== this.plan.night) {
      this.note({ code: "wrong_capture", span });
    } else {
      this.opened = record;
    }
  }

  private append(record: CaptureEntry, span: Span): void {
    const before = this.accepted.get(record.seq);
    if (before) {
      if (before.evidence.span.sha256 === span.sha256) {
        this.repeats++;
      } else if (!this.conflicts.has(record.seq)) {
        this.conflicts.add(record.seq);
        this.note({
          code: "sequence_conflict", span, seq: record.seq,
          message: "first frame at byte " + before.evidence.span.from,
        });
      }
      return;
    }
    if (this.closeSeq !== null) {
      this.note({ code: "after_close", span, seq: record.seq });
      return;
    }
    if (record.seq <= this.highestSeq) {
      this.note({ code: "late_sequence", span, seq: record.seq });
      return;
    }
    if (record.tick < this.furthestTick) {
      this.note({ code: "clock_reversed", span, seq: record.seq });
      return;
    }
    if (record.seq !== this.highestSeq + 1) {
      this.note({
        code: "sequence_gap", span, seq: record.seq,
        message: "expected " + (this.highestSeq + 1),
      });
    }
    this.highestSeq = record.seq;
    this.furthestTick = record.tick;
    if (record.type === "close") {
      this.closeSeq = record.seq;
    }
    this.accepted.set(record.seq, {
      record,
      evidence: { station: this.expectedStation, source: this.source, span },
    });
  }

  push(bytes: Uint8Array): void {
    if (this.result) {
      throw new Error("copy already closed");
    }
    if (this.bytes + bytes.byteLength > MAX_CAPTURE_BYTES) {
      throw new Error("capture exceeds the input size limit");
    }
    this.bytes += bytes.byteLength;
    this.inputHash.update(bytes);
    this.frameReader.push(bytes);
  }

  finish(): CopyResult {
    if (this.result) {
      return this.result;
    }
    this.frameReader.finish();
    if (!this.opened || this.closeSeq === null) {
      this.note({ code: this.opened ? "missing_close" : "no_header" });
    }
    this.result = {
      source: this.source,
      opened: this.opened,
      accepted: this.accepted,
      conflicts: this.conflicts,
      bytes: this.bytes,
      digest: this.inputHash.digest("hex"),
      closeSeq: this.closeSeq,
      repeats: this.repeats,
      faults: this.faults,
    };
    return this.result;
  }
}

/**
 * A station delivery assembled from one or more physical copies. A copy never
 * overrides another copy by read order: the same sequence with different content
 * is quarantined, and only identical records are combined.
 */
export class StationCapture {
  private readonly copies: { source: string; copy: CaptureCopy }[] = [];
  private readonly defaultSource: string;
  private final: Capture | undefined;

  constructor(readonly expectedStation: string, readonly plan: NightPlan, defaultSource = "capture") {
    if (!plan.stations.some(station => station.id === expectedStation)) {
      throw new Error("unknown capture station: " + expectedStation);
    }
    this.defaultSource = defaultSource;
  }

  /** Add another physical copy of the same delivery, addressed by its own name. */
  addCopy(source: string): this {
    if (this.final) {
      throw new Error("capture already closed");
    }
    if (!source || this.copies.some(item => item.source === source)) {
      throw new Error("copy names must be unique and nonempty");
    }
    this.copies.push({ source, copy: new CaptureCopy(source, this.expectedStation, this.plan) });
    return this;
  }

  private copyFor(source: string): CaptureCopy {
    let item = this.copies.find(row => row.source === source);
    if (!item) {
      item = { source, copy: new CaptureCopy(source, this.expectedStation, this.plan) };
      this.copies.push(item);
    }
    return item.copy;
  }

  async readCopy(path: string, chunkSize: number, source: string): Promise<void> {
    if (this.final) {
      throw new Error("capture already closed");
    }
    this.addCopy(source);
    const copy = this.copies.find(item => item.source === source)!.copy;
    for await (const chunk of createReadStream(path, { highWaterMark: chunkSize })) {
      copy.push(chunk as Buffer);
    }
  }

  /** The default single-copy entry point keeps its historical meaning. */
  push(bytes: Uint8Array): void {
    if (this.final) {
      throw new Error("capture already closed");
    }
    this.copyFor(this.defaultSource).push(bytes);
  }

  pushCopy(source: string, bytes: Uint8Array): void {
    if (this.final) {
      throw new Error("capture already closed");
    }
    this.copyFor(source).push(bytes);
  }

  finish(): Capture {
    if (this.final) {
      return this.final;
    }
    if (this.copies.length === 0) {
      // An empty delivery still has a (empty) default copy so that callers can
      // observe a missing header rather than an internal error.
      this.copies.push({ source: this.defaultSource, copy: new CaptureCopy(this.defaultSource, this.expectedStation, this.plan) });
    }
    const ordered = this.copies.slice().sort((a, b) => a.source.localeCompare(b.source, "en"));
    const results = ordered.map(item => item.copy.finish());
    this.final = mergeCopies(this.expectedStation, results);
    return this.final;
  }
}

function mergeCopies(station: string, copies: CopyResult[]): Capture {
  const summaries: CopySummary[] = copies.map(copy => ({
    source: copy.source,
    bytes: copy.bytes,
    digest: copy.digest,
    closeSeq: copy.closeSeq,
    complete: copy.faults.length === 0 && copy.closeSeq !== null,
    repeats: copy.repeats,
    faults: (copies.length === 1 ? copy.faults : copy.faults.map(fault => ({ source: copy.source, ...fault }))),
  }));
  // Single-copy faults keep their original shape; combined faults name the
  // physical copy they came from so an operator can still locate them.
  const faults = copies.flatMap(copy => copies.length === 1
    ? copy.faults
    : copy.faults.map(fault => ({ source: copy.source, ...fault })));
  const repeats = copies.reduce((total, copy) => total + copy.repeats, 0);
  const bytes = copies.reduce((total, copy) => total + copy.bytes, 0);
  const digest = copies.length === 1
    ? copies[0].digest
    : createHash("sha256").update(copies.map(copy => copy.digest).sort().join(":")).digest("hex");
  const device = copies.find(copy => copy.opened)?.opened?.device ?? null;

  // A single copy degenerates to the historical strict reading: complete only
  // when that copy alone is contiguous and sealed.
  if (copies.length === 1) {
    const only = copies[0];
    return {
      station,
      device,
      bytes,
      digest,
      closeSeq: only.closeSeq,
      complete: only.faults.length === 0 && only.closeSeq !== null,
      sameDelivery: only.opened !== undefined,
      accepted: [...only.accepted.values()].filter(entry => !only.conflicts.has(entry.record.seq)),
      repeats,
      faults,
      copies: summaries,
    };
  }

  // Several copies may only be combined when they demonstrably describe the
  // same delivery. A missing or contradictory header leaves them unmerged.
  let merged = true;
  for (const copy of copies) {
    if (!copy.opened) {
      merged = false;
      faults.push({ code: "copy_unconfirmed", source: copy.source, message: "copy has no verified open record" });
    }
  }
  if (merged) {
    const first = copies[0].opened!;
    for (const copy of copies.slice(1)) {
      const open = copy.opened!;
      for (const field of ["station", "night", "device"] as const) {
        if (open[field] !== first[field]) {
          merged = false;
          faults.push({
            code: "copy_mismatch", source: copy.source,
            message: "copy header differs in " + field + ": " + open[field],
          });
          break;
        }
      }
    }
  }
  if (!merged) {
    return {
      station, device, bytes, digest,
      closeSeq: null, complete: false, sameDelivery: false,
      accepted: [], repeats, faults, copies: summaries,
    };
  }

  const bySeq = new Map<number, Entry[]>();
  for (const copy of copies) {
    for (const entry of copy.accepted.values()) {
      const group = bySeq.get(entry.record.seq) ?? [];
      group.push(entry);
      bySeq.set(entry.record.seq, group);
    }
  }

  const accepted = new Map<number, Entry>();
  let quarantined = 0;
  for (const [seq, group] of bySeq) {
    // A copy that quarantined this sequence could not read one unambiguous
    // record, so no other copy is allowed to silently stand in for it.
    const ambiguous = copies.some(copy => copy.conflicts.has(seq));
    const key = recordKey(group[0].record);
    if (ambiguous || group.some(entry => recordKey(entry.record) !== key)) {
      quarantined++;
      faults.push({
        code: "copy_conflict", seq,
        message: "copies disagree or one copy is internally ambiguous at sequence " + seq,
      });
      continue;
    }
    // Identical records are interchangeable; pick the copy with the smallest
    // name so the choice never depends on the order copies were read.
    const chosen = group.slice().sort((a, b) => a.evidence.source.localeCompare(b.evidence.source, "en"))[0];
    accepted.set(seq, chosen);
  }

  const closeSeqs = [...accepted.values()].filter(entry => entry.record.type === "close").map(entry => entry.record.seq);
  let closeSeq: number | null = null;
  if (closeSeqs.length === 0) {
    faults.push({ code: "missing_close" });
  } else if (new Set(closeSeqs).size > 1) {
    faults.push({ code: "copy_mismatch", message: "copies close at different sequences" });
  } else {
    closeSeq = closeSeqs[0];
  }

  let afterClose = 0;
  if (closeSeq !== null) {
    for (const [seq, entry] of accepted) {
      if (seq > closeSeq) {
        accepted.delete(seq);
        afterClose++;
        faults.push({ code: "after_close", seq, source: entry.evidence.source });
      }
    }
  }

  // The merged chain must be contiguous; gaps that no copy filled stay visible.
  let gaps = 0;
  if (closeSeq !== null) {
    for (let seq = 1; seq <= closeSeq; seq++) {
      if (!accepted.has(seq)) {
        gaps++;
        if (gaps === 1) {
          faults.push({ code: "sequence_gap", seq, message: "no copy supplies this sequence" });
        }
      }
    }
  }

  // Sequence order must also advance the device clock after combination. A
  // record that another copy supplies in valid order is still usable, so only
  // records no copy can place in order are withdrawn.
  const sorted = [...accepted.keys()].sort((a, b) => a - b);
  let running = 0;
  let reversed = 0;
  for (const seq of sorted) {
    const entry = accepted.get(seq)!;
    if (entry.record.tick < running) {
      reversed++;
      faults.push({ code: "clock_reversed", seq, source: entry.evidence.source });
    } else {
      running = entry.record.tick;
    }
  }


  const complete = closeSeq !== null && gaps === 0 && quarantined === 0 && afterClose === 0 && reversed === 0;
  return {
    station, device, bytes, digest, closeSeq, complete, sameDelivery: true,
    accepted: [...accepted].sort(([a], [b]) => a - b).map(([, entry]) => entry),
    repeats, faults, copies: summaries,
  };
}

export function captureEntries<K extends CaptureEntry["type"]>(
  capture: Capture, type: K,
): Entry<Extract<CaptureEntry, { type: K }>>[] {
  return capture.accepted.filter(
    (entry): entry is Entry<Extract<CaptureEntry, { type: K }>> => entry.record.type === type,
  );
}


export async function readCopy(
  reader: StationCapture, path: string, chunkSize: number, source: string,
): Promise<void> {
  await reader.readCopy(path, chunkSize, source);
}

export async function readCapture(
  path: string, station: string, plan: NightPlan, chunkSize: number,
): Promise<Capture> {
  const reader = new StationCapture(station, plan);
  await readCopy(reader, path, chunkSize, path);
  return reader.finish();
}

export async function readDeliveries(
  inputs: { station: string; copies: { source: string; path: string }[] }[],
  plan: NightPlan, chunkSize: number,
): Promise<Capture[]> {
  const known = new Set(plan.stations.map(station => station.id));
  const used = new Set<string>();
  const captures: Capture[] = [];
  for (const input of inputs) {
    if (!known.has(input.station) || used.has(input.station)) {
      throw new Error("unknown or duplicate source for station " + input.station);
    }
    used.add(input.station);
    const reader = new StationCapture(input.station, plan);
    for (const copy of input.copies) {
      await readCopy(reader, copy.path, chunkSize, copy.source);
    }
    captures.push(reader.finish());
  }
  return captures;
}
