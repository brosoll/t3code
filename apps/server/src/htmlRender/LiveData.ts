// oxlint-disable effecttsgo/node-builtin-import -- Watch the parent directory across atomic renames.
import { watch } from "node:fs";

import { isNetworkPath } from "@t3tools/shared/path";
import type * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type * as Take from "effect/Take";

import { openMediaFile } from "../assets/MediaFile.ts";
import { makeIsServerInternalPath } from "../auth/serverInternalPaths.ts";

const MAX_BYTES = 64 * 1024;
const MAX_CARDS = 128;
type Sample = { readonly json: string; readonly done: boolean };

export class HtmlRenderDataError extends Schema.TaggedError<HtmlRenderDataError>()(
  "HtmlRenderDataError",
  { cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return "Pass an absolute path to a readable local .json file containing a JSON object of at most 64 KiB.";
  }
}

export class LiveData extends Context.Service<
  LiveData,
  {
    readonly start: (id: string, filePath: string) => Effect.Effect<void, HtmlRenderDataError>;
    readonly stop: (id: string) => Effect.Effect<void>;
    readonly subscribe: (id: string) => Stream.Stream<Sample>;
  }
>()("t3/htmlRender/LiveData") {}

const readSample = Effect.fn("LiveData.readSample")(
  function* (path: string) {
    const file = yield* openMediaFile(path);
    if (!file || file.info.nlink !== 1n || file.info.size > MAX_BYTES) return;
    return yield* Effect.tryPromise(async () => {
      // Read one byte past the limit in case the producer grew the file after stat.
      const buffer = new Uint8Array(MAX_BYTES + 1);
      let filled = 0;
      while (filled < buffer.length) {
        const { bytesRead } = await file.handle.read(buffer, filled, buffer.length - filled);
        if (bytesRead === 0) break;
        filled += bytesRead;
      }
      if (filled > MAX_BYTES) return;
      const json = new TextDecoder("utf-8", { fatal: true }).decode(buffer.subarray(0, filled));
      const value: unknown = JSON.parse(json);
      if (!value || typeof value !== "object" || Array.isArray(value)) return;
      return { json, done: "done" in value && value.done === true };
    });
  },
  Effect.scoped,
  Effect.orElseSucceed(() => undefined),
);

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const isServerInternalPath = yield* makeIsServerInternalPath;
  const feeds = new Map<
    string,
    { samples: PubSub.PubSub<Take.Take<Sample>>; close: Effect.Effect<void> }
  >();

  const stop = Effect.fn("LiveData.stop")(function* (id: string) {
    const feed = feeds.get(id);
    if (!feed) return;
    feeds.delete(id);
    yield* feed.close;
  });

  const start = Effect.fn("LiveData.start")(function* (id: string, filePath: string) {
    if (!path.isAbsolute(filePath) || isNetworkPath(filePath))
      return yield* new HtmlRenderDataError();
    const resolved = yield* fs
      .realPath(filePath)
      .pipe(Effect.mapError((cause) => new HtmlRenderDataError({ cause })));
    if (
      isNetworkPath(resolved) ||
      !/\.json$/i.test(resolved) ||
      (yield* isServerInternalPath(resolved))
    ) {
      return yield* new HtmlRenderDataError();
    }
    const first = yield* readSample(resolved);
    if (!first) return yield* new HtmlRenderDataError();
    // Only the latest value matters, including for a slow or reconnecting viewer.
    const samples = yield* PubSub.sliding<Take.Take<Sample>>({ capacity: 1, replay: 1 });
    yield* PubSub.publish(samples, [first]);
    let close = Effect.void;
    if (first.done) {
      yield* PubSub.end(samples, Exit.void);
    } else {
      const changes = yield* Queue.sliding<void, Cause.Done>(1);
      const name = path.basename(resolved);
      const watcher = yield* Effect.try({
        try: () =>
          watch(path.dirname(resolved), (_, changed) => {
            if (!changed || changed === name) Queue.offerUnsafe(changes, undefined);
          }),
        catch: (cause) => new HtmlRenderDataError({ cause }),
      });
      watcher.on("error", () => Queue.endUnsafe(changes));
      // Cover a replacement between reading the initial sample and installing the watch.
      Queue.offerUnsafe(changes, undefined);
      let latest = first.json;
      const fiber = yield* Stream.fromQueue(changes).pipe(
        Stream.mapEffect(() => readSample(resolved)),
        Stream.filter((sample): sample is Sample => sample !== undefined),
        Stream.takeUntil((sample) => sample.done),
        Stream.runForEach((sample) => {
          if (sample.json === latest) return Effect.void;
          latest = sample.json;
          return PubSub.publish(samples, [sample]);
        }),
        Effect.timeoutOption("1 hour"),
        Effect.ensuring(
          Effect.sync(() => watcher.close()).pipe(Effect.andThen(PubSub.end(samples, Exit.void))),
        ),
        Effect.forkIn(scope, { startImmediately: true }),
      );
      close = Fiber.interrupt(fiber);
    }
    feeds.set(id, { samples, close });
    if (feeds.size > MAX_CARDS) {
      const oldest = feeds.keys().next().value;
      if (oldest !== undefined) yield* stop(oldest);
    }
  }, Effect.uninterruptible);

  return LiveData.of({
    start,
    stop,
    subscribe: (id) => {
      const feed = feeds.get(id);
      return feed ? Stream.fromPubSubTake(feed.samples) : Stream.empty;
    },
  });
});

export const layer = Layer.effect(LiveData, make);
