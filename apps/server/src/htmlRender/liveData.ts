// oxlint-disable effecttsgo/node-builtin-import -- Watch the parent directory across atomic renames.
import { watch } from "node:fs";
import { basename, dirname } from "node:path";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { openMediaFile } from "../assets/MediaFile.ts";

const MAX_BYTES = 64 * 1024;

// A torn write or a missing file during replacement leaves the last good sample on screen.
const readSample = (path: string) =>
  Effect.scoped(
    Effect.gen(function* () {
      const file = yield* openMediaFile(path);
      if (!file || file.info.size > MAX_BYTES) return;
      return yield* Effect.tryPromise(async () => {
        const buffer = new Uint8Array(MAX_BYTES + 1);
        const { bytesRead } = await file.handle.read(buffer);
        if (bytesRead > MAX_BYTES) return;
        const json = new TextDecoder("utf-8", { fatal: true }).decode(
          buffer.subarray(0, bytesRead),
        );
        const value: unknown = JSON.parse(json);
        if (!value || typeof value !== "object" || Array.isArray(value)) return;
        return { json, done: "done" in value && value.done === true };
      });
    }),
  ).pipe(Effect.catch(() => Effect.succeed(undefined)));

type Sample = { readonly json: string; readonly done: boolean };

export function makeLiveData() {
  const feeds = new Map<string, SubscriptionRef.SubscriptionRef<Sample | undefined>>();
  return {
    start: Effect.fn("LiveData.start")(function* (id: string, path: string) {
      const ref = yield* SubscriptionRef.make<Sample | undefined>(undefined);
      // Bound the prototype's in-memory replay cache, including finished cards.
      if (feeds.size >= 128) feeds.delete(feeds.keys().next().value!);
      feeds.set(id, ref);
      const changes = Stream.callback<void>(
        (queue) =>
          Effect.acquireRelease(
            Effect.sync(() => {
              const tick = () => Queue.offerUnsafe(queue, undefined);
              const close = () => Queue.endUnsafe(queue);
              try {
                const watcher = watch(dirname(path), (_, name) => {
                  if (!name || name === basename(path)) tick();
                });
                watcher.on("error", close);
                tick();
                return watcher;
              } catch {
                close();
                return undefined;
              }
            }),
            (watcher) => Effect.sync(() => watcher?.close()),
          ),
        { bufferSize: 1, strategy: "sliding" },
      );
      yield* changes.pipe(
        Stream.takeWhile(() => feeds.get(id) === ref),
        Stream.mapEffect(() => readSample(path)),
        Stream.filter((sample): sample is Sample => sample !== undefined),
        Stream.changesWith((a, b) => a.json === b.json),
        Stream.takeUntil((sample) => sample.done),
        Stream.runForEach((sample) => SubscriptionRef.set(ref, sample)),
        Effect.timeoutOption("1 hour"),
        Effect.forkScoped,
      );
    }),
    subscribe: (id: string) => {
      const ref = feeds.get(id);
      return ref
        ? SubscriptionRef.changes(ref).pipe(
            Stream.filter((sample): sample is Sample => sample !== undefined),
            Stream.takeUntil((sample) => sample.done),
          )
        : Stream.empty;
    },
  };
}
