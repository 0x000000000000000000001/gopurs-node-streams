# gopurs-node-streams

Go adaptation of the `Node.Stream` and `Node.Stream.Aff` PureScript library
(`purescript-node-streams`). The public API is in `src/Node/`; the sibling `.go`
file supplies the Go FFI backed by Go `io.Reader` / `io.Writer` adapters and
`Node.EventEmitter`, and the `.js` files keep JavaScript FFI parity.

## Local Go development

This checkout is part of the gopurs library family. Use the
[local Go development guide](../gopurs/README.md#develop-one-library-locally)
for toolchain setup, sibling dependencies, Spago configuration (`spago.yaml`),
and Go commands. Run the native preflight and PureScript test suite (`Test.Main`)
with:

```sh
./bin/test
./bin/test --dev
```

## Native `pipe` behavior

The native `pipe` implementation forwards source `data` events into the actual
destination writer, then finishes the destination on source `end` unless
`pipe'` selects `{ end: false }`. It reports write, short-write, and close
errors, uses `CloseWrite` for duplex sockets when available, and does not start
a second reader for existing network or HTTPS producers. Default file streams
use the paired `gopurs-node-fs` adapters. Register completion and error
listeners before starting a native pipe.

`bin/test` first runs `test/pipe-native.mjs` against the real `EventEmitter`
and compiler runtime sources. Set `GOPURS_NATIVE_TEST_RACE=1` for Go race
detection. General `read`, pause/resume, unpipe, pipeline, and transform
implementations are outside this adapter. A file producer may continue reading
to EOF after a pipe detaches on destination error; no general producer
cancellation is claimed.

## Overview

A wrapper for Node's [Stream API](https://nodejs.org/api/stream.html).

## Documentation

Module documentation is [published on Pursuit](https://pursuit.purescript.org/packages/purescript-node-streams).
