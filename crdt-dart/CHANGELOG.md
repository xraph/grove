## 1.10.7

- fix(crdt): limit how deep a value can nest
- fix(crdt): refuse a change of an unknown type
- fix(crdt): repair what else a peer can send that stops others
- fix(crdt): repair set, counter and document states with missing parts
- fix(crdt): refuse malformed list changes and read damaged state safely
- fix(crdt): give the same result whatever order edits arrive in (#60)

## 1.10.3

- fix(crdt): track model writes and preserve sync ordering
- fix(crdt-dart): preserve peer edits on undo and persist before checkpoints
- fix(crdt): repair collaboration, streaming, and sync recovery
- fix(crdt): recover websocket requests and presence overflow
- feat(crdt): add paced collaboration and edit-stable cursors

## 1.2.0

- No changes to the client library since 1.0.0.

## 1.0.0

- Initial release.
