# Live HTML prototype (web and desktop)

In a dev build, run this from the checkout. Use a fresh file for each card.

```sh
file=$(mktemp --suffix=.json)
echo '{"percent":0}' > "$file"
echo "$(pwd)/scripts/live-html/progress.html and $file"
```

In a full-access thread, ask the agent to preview the HTML and call `html_render` with the two printed paths:

```json
{
  "title": "Download demo",
  "height": 100,
  "path": "/absolute/path/to/progress.html",
  "live": { "kind": "jsonFile", "path": "/absolute/path/to/progress.json" }
}
```

Once the turn finishes, run the simulated producer in the same shell:

```sh
for i in $(seq 1 100); do
  printf '{"percent":%s,"done":%s}\n' "$i" "$([ "$i" = 100 ] && echo true || echo false)" > "$file.new"
  mv "$file.new" "$file"
  sleep 0.12
done
```

Reload the chat. The card should still read **Done · 100%**. The first `done: true` stops the watch. The file must contain a valid object when published. Later invalid or incomplete writes leave the last good sample on screen. The server keeps the latest sample for up to 128 cards in memory, not across server restarts. Watches expire after one hour. Only publish non-sensitive JSON objects (64 KiB maximum); the HTML page receives the entire object. `window.t3.onData(callback)` returns an unsubscribe function. This is a latest-value feed, not an event log.
