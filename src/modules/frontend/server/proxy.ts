// Thin HTTP -> gRPC proxy: browsers can't call gRPC directly, so this serves the master's
// GetDependencies as JSON on /api/dependencies.
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { join } from "node:path";

const MASTER = `${process.env.MASTER_GRPC_HOST ?? "localhost"}:${process.env.MASTER_GRPC_PORT ?? "50051"}`;
const PORT = Number(process.env.PROXY_PORT ?? 3001);
const DEADLINE_MS = 2000;

const definition = protoLoader.loadSync(join(import.meta.dir, "../proto/master_dependencies.proto"), {
  longs: Number,
  enums: String,
  // Zero-valued fields must stay in the JSON: file 0 and column 0 are real ids.
  defaults: true,
  arrays: true,
});
const proto = grpc.loadPackageDefinition(definition) as any;
const client = new proto.PartitionSummaryService(MASTER, grpc.credentials.createInsecure());

// indFileId narrows the listed INDs to those involving that file; see DependencyQuery.
function getDependencies(indFileId: number | null): Promise<unknown> {
  const query = indFileId === null ? {} : { indFileId };
  return new Promise((resolve, reject) => {
    client.getDependencies(query, { deadline: Date.now() + DEADLINE_MS }, (err: grpc.ServiceError | null, res: unknown) =>
      err ? reject(err) : resolve(res),
    );
  });
}

Bun.serve({
  port: PORT,
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname !== "/api/dependencies") {
      return new Response("Not found", { status: 404 });
    }
    const indFile = url.searchParams.get("indFile");
    if (indFile !== null && !/^\d+$/.test(indFile)) {
      return Response.json({ error: `indFile must be a file id, not "${indFile}"` }, { status: 400 });
    }
    const indFileId = indFile === null ? null : Number(indFile);
    try {
      return Response.json(await getDependencies(indFileId));
    } catch (err) {
      return Response.json(
        { error: `master unreachable at ${MASTER}: ${(err as Error).message}` },
        { status: 502 },
      );
    }
  },
});

console.log(`[proxy] http://localhost:${PORT}/api/dependencies -> master at ${MASTER}`);
