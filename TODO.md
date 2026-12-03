# TODO / deferred ideas

## Browser / crawling

Context: sync run 159 (2026-11-10) lost 4 website sources (gloo-edge, gloo-gateway-v1,
helm, istio) because the `qdrant/browserless` pod was OOMKilled (4Gi limit) while
rendering huge pages, and each source's 5s retry fired while browserless was still
restarting. Fixed in code: the real connection error is reported, remote
connects retry for ~2 min, and pages over 4x `max_size` (uncompressed, via a HEAD
with `Accept-Encoding: identity`) are skipped before rendering, with their links
taken from the raw HTML. Still open:

- **Size probe gaps.** Servers that ignore `identity` and answer compressed, or send
  no `Content-Length` (chunked), are not pre-skipped and still get rendered. Catching
  those would need a streaming GET that aborts past the threshold.
- **Make the 4x pre-skip factor configurable** per source if a site needs it.
- **Browserless deployment (infra, not this repo).** Raise the memory limit above 4Gi
  or cap `/dev/shm` (currently a 4Gi memory-backed emptyDir that counts against the
  same limit). `CONCURRENT=4` is more than doc2vec uses (one session at a time).
- **Exclude `_print` pages** in the kubernetes source config (`exclude_paths`/pattern):
  they duplicate content already indexed page by page.

## Dependencies / CI

- **web-tree-sitter 0.26+ (Snyk #138, #146, closed).** The 0.26+ runtime renamed its
  wasm to `web-tree-sitter.wasm` and its new ABI rejects the prebuilt
  `tree-sitter-wasms` grammars (last published 0.1.13, Oct 2025, built with
  tree-sitter-cli 0.20). Upgrading would make code chunking fall back to token
  chunking for every language. Revisit once a grammar package built for the new ABI
  exists.
- **@chonkiejs/core 0.0.10+ (Snyk #140, closed).** Needs musl binaries of
  `@kreuzberg/tree-sitter-language-pack` that are not published, which breaks the
  Wolfi Docker build.
- **GitHub Actions on Node 20.** The v2.18.0 tag run warns that `actions/checkout@v4`,
  `docker/login-action@v3`, `docker/setup-qemu-action@v3`, `docker/setup-buildx-action@v3`
  and `softprops/action-gh-release@v2` target the deprecated Node 20 runtime. Move to
  majors that run on Node 24 (keeping the SHA pins from #151).
