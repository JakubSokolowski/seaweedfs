import * as crypto from "node:crypto";
import * as sdk from "@jakubsokolowski/savescum";

const MASTER_URL = (process.env.MASTER_URL ?? "http://master:9333").replace(/\/+$/, "");
const FILER_URL = (process.env.FILER_URL ?? "http://filer:8888").replace(/\/+$/, "");
const WORKER_COUNT = 3;

function sha256(buf: Buffer | string): string {
  return crypto.createHash("sha256").update(buf).digest("hex").slice(0, 16);
}

async function fetchJson(
  url: string,
  init?: RequestInit,
  timeoutMs = 1200
): Promise<{ ok: boolean; status: number; json: Record<string, unknown> | null }> {
  const signal = AbortSignal.timeout(timeoutMs);
  try {
    const res = await fetch(url, { ...init, signal });
    let json: Record<string, unknown> | null = null;
    try {
      json = (await res.json()) as Record<string, unknown>;
    } catch {
      json = null;
    }
    if (signal.aborted) {
      return { ok: false, status: 0, json: null };
    }
    return { ok: true, status: res.status, json };
  } catch {
    return { ok: false, status: 0, json: null };
  }
}

async function fetchBytes(
  url: string,
  init?: RequestInit,
  timeoutMs = 1200
): Promise<{ ok: boolean; status: number; bytes: Buffer }> {
  const signal = AbortSignal.timeout(timeoutMs);
  try {
    // Request identity encoding so SeaweedFS decompresses server-side and Bun's
    // fetch() cannot race AbortSignal.timeout() against async gzip decompression
    // and resolve res.arrayBuffer() with 0 bytes instead of throwing TimeoutError.
    const headers = new Headers(init?.headers);
    if (!headers.has("accept-encoding")) {
      headers.set("accept-encoding", "identity");
    }
    const res = await fetch(url, { ...init, headers, signal });
    const ab = await res.arrayBuffer();
    if (signal.aborted) {
      return { ok: false, status: 0, bytes: Buffer.alloc(0) };
    }
    return { ok: true, status: res.status, bytes: Buffer.from(ab) };
  } catch {
    return { ok: false, status: 0, bytes: Buffer.alloc(0) };
  }
}

async function uploadBlob(url: string, payload: Buffer, filename: string, timeoutMs = 1500): Promise<number> {
  try {
    const form = new FormData();
    form.append("file", new Blob([payload]), filename);
    const res = await fetch(url, {
      method: "POST",
      body: form,
      signal: AbortSignal.timeout(timeoutMs),
    });
    await res.arrayBuffer().catch(() => undefined);
    return res.status;
  } catch {
    return 0;
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log("driver: waiting for SeaweedFS master + 3 volume servers + filer");
  for (let attempt = 1; attempt <= 300; attempt++) {
    const st = await fetchJson(`${MASTER_URL}/dir/status`, undefined, 600);
    if (st.ok && st.status === 200 && st.json) {
      const topo = st.json.Topology as Record<string, unknown> | undefined;
      const dcs = (topo?.DataCenters as Array<Record<string, unknown>> | undefined) ?? [];
      let volServers = 0;
      for (const dc of dcs) {
        const racks = (dc.Racks as Array<Record<string, unknown>> | undefined) ?? [];
        for (const rack of racks) {
          const nodes = (rack.DataNodes as Array<Record<string, unknown>> | undefined) ?? [];
          volServers += nodes.length;
        }
      }
      if (volServers >= 3) {
        const probe = await fetchBytes(`${FILER_URL}/`, undefined, 600);
        if (probe.ok && probe.status === 200) {
          // Verify assignment with 002 replication works
          const assign = await fetchJson(`${MASTER_URL}/dir/assign?replication=002`, undefined, 1500);
          if (assign.ok && assign.status === 200 && assign.json?.fid) {
            console.log(`driver: SeaweedFS cluster ready attempt=${attempt} volServers=${volServers}`);
            return;
          }
        }
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for SeaweedFS cluster");
}

async function configureFilerFsync(): Promise<void> {
  // SeaweedFS durability on power loss is opt-in (PR #11943):
  // - Volume writes/deletes require ?fsync=true.
  // - Filer writes honor ?fsync=true or a filer.conf path rule with fsync=true.
  // - Filer HTTP DELETE does not read ?fsync=true from the query string; it only
  //   syncs LevelDB2 when a matching filer.conf path rule has fsync=true.
  const conf = JSON.stringify({
    version: 2,
    locations: [{ locationPrefix: "/", fsync: true }],
  });
  const payload = Buffer.from(conf, "utf8");
  for (let attempt = 1; attempt <= 20; attempt++) {
    const status = await uploadBlob(
      `${FILER_URL}/etc/seaweedfs/filer.conf?fsync=true`,
      payload,
      "filer.conf",
      1500
    );
    if (status === 201) {
      const check = await fetchBytes(`${FILER_URL}/etc/seaweedfs/filer.conf`, undefined, 1000);
      if (check.ok && check.status === 200 && check.bytes.toString("utf8").includes('"fsync":true')) {
        // Allow the filer's local metadata subscriber to reload FilerConf before faults start.
        await Bun.sleep(250);
        console.log(`driver: configured /etc/seaweedfs/filer.conf with fsync=true attempt=${attempt}`);
        return;
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("failed to configure /etc/seaweedfs/filer.conf with fsync=true");
}

await waitForClusterReady();
await configureFilerFsync();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting SeaweedFS ${prepared.engine} workload`);

// Confirmed replicated volume blobs (002 = 3 copies across vol1, vol2, vol3)
interface BlobMeta {
  fid: string;
  volumeId: string;
  hash: string;
  len: number;
  uploadUrl: string;
}
const ackedBlobs = new Map<string, BlobMeta>();
const liveDelBlobs: BlobMeta[] = [];
const deletedBlobs = new Map<string, BlobMeta>();

// Confirmed filer files
const ackedFiler = new Map<string, { hash: string; len: number }>();
const liveFilerSlots: string[] = [];
const deletedFilerSlots = new Set<string>();

let seq = 0;

function makePayload(tag: string, sizeBytes: number): Buffer {
  const header = `SEAWEED|${tag}|${sizeBytes}|`;
  const repeat = Math.max(1, Math.ceil(sizeBytes / header.length));
  return Buffer.from(header.repeat(repeat).slice(0, sizeBytes), "utf8");
}

async function opVolumeUpload(workerId: number): Promise<void> {
  const assign = await fetchJson(`${MASTER_URL}/dir/assign?replication=002`, undefined, 1000);
  if (!assign.ok || assign.status !== 200 || !assign.json?.fid || !assign.json?.url) {
    sdk.reachable("assign_failed");
    return;
  }
  const fid = String(assign.json.fid);
  const volUrl = String(assign.json.url);
  const volumeId = fid.split(",")[0];
  const n = ++seq;
  const size = 2048 + sdk.randomInt(16384);
  const payload = makePayload(`b_${n}_w${workerId}_${sdk.randomU32().toString(16)}`, size);
  const hash = sha256(payload);

  const status = await uploadBlob(`http://${volUrl}/${fid}?fsync=true`, payload, `b_${n}.bin`, 1500);
  if (status === 201) {
    const meta: BlobMeta = { fid, volumeId, hash, len: payload.length, uploadUrl: volUrl };
    if (sdk.randomInt(4) === 0) {
      liveDelBlobs.push(meta);
    } else {
      ackedBlobs.set(fid, meta);
    }
    sdk.reachable("vol_upload_acked");
    sdk.explore("acked_blobs", String(Math.min(40, ackedBlobs.size)));
  } else {
    sdk.reachable("vol_upload_failed");
  }
}

async function opVolumeDelete(): Promise<void> {
  if (liveDelBlobs.length === 0) return;
  const idx = sdk.randomInt(liveDelBlobs.length);
  const meta = liveDelBlobs[idx];
  liveDelBlobs.splice(idx, 1);

  const res = await fetchBytes(
    `http://${meta.uploadUrl}/${meta.fid}?fsync=true`,
    { method: "DELETE" },
    1200
  );
  if (res.ok && (res.status === 202 || res.status === 200)) {
    deletedBlobs.set(meta.fid, meta);
    sdk.reachable("vol_delete_acked");
  }
}

async function opFilerWrite(workerId: number): Promise<void> {
  const n = ++seq;
  const isSlot = sdk.randomInt(4) === 0;
  const path = isSlot ? `/slots/s_${n}.bin` : `/durable/f_${n}.bin`;
  const size = 1024 + sdk.randomInt(8192);
  const payload = makePayload(`f_${n}_w${workerId}_${sdk.randomU32().toString(16)}`, size);
  const hash = sha256(payload);

  const status = await uploadBlob(`${FILER_URL}${path}?fsync=true`, payload, `f_${n}.bin`, 1500);
  if (status === 201) {
    if (isSlot) {
      liveFilerSlots.push(path);
    } else {
      ackedFiler.set(path, { hash, len: payload.length });
    }
    sdk.reachable("filer_write_acked");
    sdk.explore("acked_filer", String(Math.min(40, ackedFiler.size)));
  } else {
    sdk.reachable("filer_write_failed");
  }
}

async function opFilerDelete(): Promise<void> {
  if (liveFilerSlots.length === 0) return;
  const idx = sdk.randomInt(liveFilerSlots.length);
  const path = liveFilerSlots[idx];
  liveFilerSlots.splice(idx, 1);

  const res = await fetchBytes(`${FILER_URL}${path}`, { method: "DELETE" }, 1200);
  if (res.ok && (res.status === 204 || res.status === 200)) {
    deletedFilerSlots.add(path);
    sdk.reachable("filer_delete_acked");
  }
}

async function opVacuum(): Promise<void> {
  const res = await fetchJson(`${MASTER_URL}/vol/vacuum?garbageThreshold=0.05`, undefined, 1500);
  if (res.ok && res.status === 200) {
    sdk.reachable("vacuum_triggered");
  }
}

async function opVerify(): Promise<void> {
  // 1. Verify acked replicated blobs across replicas via /dir/lookup
  if (ackedBlobs.size > 0) {
    const fids = Array.from(ackedBlobs.keys());
    const fid = fids[sdk.randomInt(fids.length)];
    const meta = ackedBlobs.get(fid)!;

    const lookup = await fetchJson(
      `${MASTER_URL}/dir/lookup?volumeId=${meta.volumeId}`,
      undefined,
      1000
    );
    if (lookup.ok && lookup.status === 200 && lookup.json) {
      const locs = (lookup.json.locations as Array<{ url?: string }> | undefined) ?? [];
      if (locs.length > 0) {
        let answered = 0;
        let found = 0;
        let notFound = 0;
        const missingUrls: string[] = [];

        for (const loc of locs) {
          if (!loc.url) continue;
          const r = await fetchBytes(`http://${loc.url}/${meta.fid}`, undefined, 1000);
          if (!r.ok) continue;
          if (r.status === 200) {
            answered += 1;
            found += 1;
            const gotHash = sha256(r.bytes);
            const intact = r.bytes.length === meta.len && gotHash === meta.hash;
            sdk.always(
              "seaweed_blob_data_intact",
              intact,
              `fid=${meta.fid}_url=${loc.url}_gotLen=${r.bytes.length}_expLen=${meta.len}`
            );
            if (!intact) {
              console.error(
                `DEFECT seaweed_blob_data_intact fid=${meta.fid} url=${loc.url} gotLen=${r.bytes.length} expLen=${meta.len} gotHash=${gotHash} expHash=${meta.hash}`
              );
              await sdk.flush();
            }
          } else if (r.status === 404) {
            answered += 1;
            notFound += 1;
            missingUrls.push(loc.url);
          }
        }

        if (answered > 0) {
          // If a replica explicitly returned 404 for a 201-acked 002 blob, replica lost data!
          const consistent = notFound === 0;
          sdk.always(
            "seaweed_blob_replica_consistent",
            consistent,
            `fid=${meta.fid}_found=${found}_404=${notFound}_missing=${missingUrls.join(",")}`
          );
          if (!consistent) {
            console.error(
              `DEFECT seaweed_blob_replica_consistent fid=${meta.fid} found=${found} notFound=${notFound} missing=${missingUrls.join(",")}`
            );
            await sdk.flush();
          }

          // If ALL known replicas answered and NONE has the blob, it was completely lost!
          if (answered === locs.length) {
            const survived = found > 0;
            sdk.always(
              "seaweed_blob_survives_quorum",
              survived,
              `fid=${meta.fid}_replicas=${locs.length}_found=${found}`
            );
            if (!survived) {
              console.error(
                `DEFECT seaweed_blob_survives_quorum fid=${meta.fid} lost on ALL ${locs.length} replicas!`
              );
              await sdk.flush();
            } else {
              sdk.reachable("blob_verified");
            }
          }
        }
      }
    }
  }

  // 2. Verify deleted blobs stay deleted on all replicas
  if (deletedBlobs.size > 0) {
    const fids = Array.from(deletedBlobs.keys());
    const fid = fids[sdk.randomInt(fids.length)];
    const meta = deletedBlobs.get(fid)!;
    const lookup = await fetchJson(
      `${MASTER_URL}/dir/lookup?volumeId=${meta.volumeId}`,
      undefined,
      800
    );
    if (lookup.ok && lookup.status === 200 && lookup.json) {
      const locs = (lookup.json.locations as Array<{ url?: string }> | undefined) ?? [];
      for (const loc of locs) {
        if (!loc.url) continue;
        const r = await fetchBytes(`http://${loc.url}/${meta.fid}`, undefined, 800);
        if (r.ok && (r.status === 200 || r.status === 404)) {
          const ok = r.status === 404;
          sdk.always("seaweed_blob_delete_stays_deleted", ok, `fid=${meta.fid}_url=${loc.url}`);
          if (!ok) {
            console.error(
              `DEFECT seaweed_blob_delete_stays_deleted fid=${meta.fid} resurrected on ${loc.url}`
            );
            await sdk.flush();
          }
        }
      }
    }
  }

  // 3. Verify acked filer files exist and match exact bytes
  if (ackedFiler.size > 0) {
    const paths = Array.from(ackedFiler.keys());
    const path = paths[sdk.randomInt(paths.length)];
    const exp = ackedFiler.get(path)!;
    const r = await fetchBytes(`${FILER_URL}${path}`, undefined, 1200);
    if (r.ok && (r.status === 200 || r.status === 404)) {
      const exists = r.status === 200;
      sdk.always("seaweed_filer_file_durable", exists, `path=${path}_status=${r.status}`);
      if (!exists) {
        console.error(`DEFECT seaweed_filer_file_durable path=${path} returned 404!`);
        await sdk.flush();
      } else {
        const gotHash = sha256(r.bytes);
        const intact = r.bytes.length === exp.len && gotHash === exp.hash;
        sdk.always(
          "seaweed_filer_data_intact",
          intact,
          `path=${path}_gotLen=${r.bytes.length}_expLen=${exp.len}`
        );
        if (!intact) {
          console.error(
            `DEFECT seaweed_filer_data_intact path=${path} gotLen=${r.bytes.length} expLen=${exp.len}`
          );
          await sdk.flush();
        } else {
          sdk.reachable("filer_verified");
        }
      }
    }
  }

  // 4. Verify deleted filer files stay deleted
  if (deletedFilerSlots.size > 0) {
    const paths = Array.from(deletedFilerSlots);
    const path = paths[sdk.randomInt(paths.length)];
    const r = await fetchBytes(`${FILER_URL}${path}`, undefined, 1000);
    if (r.ok && (r.status === 200 || r.status === 404)) {
      const ok = r.status === 404;
      sdk.always("seaweed_filer_delete_stays_deleted", ok, `path=${path}_status=${r.status}`);
      if (!ok) {
        console.error(`DEFECT seaweed_filer_delete_stays_deleted path=${path} resurrected!`);
        await sdk.flush();
      }
    }
  }
}

const WORKLOAD_FEATURES = [
  "volume_upload",
  "volume_delete",
  "filer_write",
  "filer_delete",
  "vacuum",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.volume_upload) weighted.push([30, () => opVolumeUpload(workerId)]);
    if (enabled.volume_delete) weighted.push([12, () => opVolumeDelete()]);
    if (enabled.filer_write) weighted.push([22, () => opFilerWrite(workerId)]);
    if (enabled.filer_delete) weighted.push([10, () => opFilerDelete()]);
    if (enabled.vacuum) weighted.push([6, () => opVacuum()]);
    weighted.push([20, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(12) + 4);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    volume_upload: true,
    volume_delete: true,
    filer_write: true,
    filer_delete: true,
    vacuum: true,
  };
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
    probabilities: { volume_upload: 0.7, filer_write: 0.7 },
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      volume_upload: {
        weight: 3,
        apply: async (ctx, s) => {
          await opVolumeUpload(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      volume_delete: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opVolumeDelete();
          s.step += 1;
        },
      },
      filer_write: {
        weight: 2,
        apply: async (ctx, s) => {
          await opFilerWrite(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      filer_delete: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opFilerDelete();
          s.step += 1;
        },
      },
      vacuum: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opVacuum();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
