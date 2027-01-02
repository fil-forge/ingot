# How the Merkle search tree works

A Merkle search tree (MST) is a sorted map from keys to values, stored as a tree of blocks where each block is named by the hash of its contents. The hash of the top block, the root, identifies the whole map. Ingot keeps one per bucket: the keys are S3 object keys and the root is the bucket's state. The rest of this page builds the structure up from a sorted list to the way Ingot commits a write.

## A sorted list, cut into blocks

A bucket is a sorted list of object keys, each with a value. To store a long list as blocks, cut it into runs of neighbouring keys, write each run as a block, and name each block by its hash. Then write a block above them that lists those hashes, and repeat until one block is left. That last block's hash covers every key and value below it.

The question is where to cut. If every block holds a fixed number of keys, inserting one key near the start moves every cut after it, and every block changes. A B-tree avoids that by splitting blocks as they fill, but then the cuts depend on the order the keys arrived in. Two servers holding the same keys would hold different blocks and different root hashes.

An MST places the cuts using the keys themselves, so the same set of keys always gives the same blocks.

## The key's hash picks its layer

Every key is given a layer. Hash the key with SHA-256 and count the zero bits at the start of the hash, two at a time. The number of leading `00` pairs is the layer.

| Key | SHA-256 starts | First byte in bits | Layer |
| --- | --- | --- | --- |
| `img/cat.jpg` | `bc19…` | `10 11 11 00` | 0 |
| `bak/mon.tar` | `a13a…` | `10 10 00 01` | 0 |
| `doc/note.md` | `25fb…` | `00 10 01 01` | 1 |
| `img/elk.jpg` | `167a…` | `00 01 01 10` | 1 |
| `img/bee.jpg` | `088c…` | `00 00 10 00` | 2 |

A pair of bits is `00` one time in four. So three keys in four are on layer 0, about one in four reaches layer 1 or higher, one in sixteen reaches layer 2 or higher, and so on.

![Ten keys in sorted order, with two raised to layer 1 and one raised to layer 2 by their hashes](./mst-diagrams/mst-layers.svg)

Here are ten keys in sorted order. Seven are on layer 0, two hash to layer 1, and `img/bee.jpg` hashes to layer 2. The higher keys split the lower ones into runs, and those runs are the blocks.

## From layers to a tree

Each run of same-layer keys becomes a node. `img/bee.jpg` is alone on layer 2, so it is the root. On layer 1, `doc/note.md` sorts before it and `img/elk.jpg` after it, so they are in separate nodes. The seven layer 0 keys fall into four runs between the keys above them.

Before, between and after its keys, a node holds a pointer to the node of lower-layer keys that sort at that position.

![A three-layer tree: the root holds img/bee.jpg, two nodes below it hold the layer 1 keys, and four nodes hold the layer 0 keys](./mst-diagrams/mst-tree.svg)

A pointer is the hash of the node it points to. Ingot uses CIDs, the content identifiers used across Forge, so a pointer is a CID and so is every value.

Three properties follow from the picture:

- **The keys decide the shape.** A key's layer depends only on the key, and its position depends only on sort order. The same keys and values give the same nodes and the same root CID, whatever order they were written in.
- **The root CID names the whole map.** The root contains the hashes of its children, which contain the hashes of theirs. Changing any key or value anywhere changes the root.
- **The tree stays shallow without rebalancing.** One key in four moves up a layer, so each node has about four children and a tree of n keys has about log₄(n) layers: about 10 for a million keys and 15 for a billion.

## Looking up a key

A lookup starts at the root. In each node it finds the first key that is equal to or greater than the one it wants. If that key is equal, the lookup is done. Otherwise it follows the pointer just before that key and repeats in the node below. With no pointer there, the key is absent.

![Looking up img/dog.jpg reads one node on each of the three layers](./mst-diagrams/mst-get.svg)

Nodes are loaded when the walk reaches them. Opening a tree by its root CID reads nothing, and a lookup reads one node per layer.

## Writing makes new nodes

A node is named by its hash, so it cannot be edited in place. A write builds a changed copy of the node that holds the key. That copy has a new hash, so the node above needs a new copy holding the new pointer, and so on up to a new root.

Take the tree above and add `img/owl.jpg`, a layer 0 key that sorts into the rightmost node.

![Adding img/owl.jpg writes three new nodes, one on each layer, and reuses the other four](./mst-diagrams/mst-write.svg)

Three nodes are written, one on each layer. The other four are untouched, and the new nodes point at them by the same hashes as before. The old root and the two old nodes under it are still stored, and still describe the bucket as it was before the write. Moving from the old state to the new one is a change to a single pointer, from the old root's CID to the new one's.

Updating a value works the same way: the node holding the key is copied with the new value, then each node above it.

## When a key cuts a node in two

A new key does not always fit beside the keys already there. Add `img/cow.jpg`, which hashes to layer 1 and sorts between `img/cat.jpg` and `img/dog.jpg`.

![Adding img/cow.jpg, a layer 1 key, cuts the layer 0 node that held img/cat.jpg and img/dog.jpg in two](./mst-diagrams/mst-split.svg)

The new key joins `img/elk.jpg` in its layer 1 node. The layer 0 node that held `img/cat.jpg` and `img/dog.jpg` sorted entirely before `img/elk.jpg`, but the new key sorts into the middle of it. So that node is cut in two where the new key sorts, and the halves hang off the pointers on each side of `img/cow.jpg`.

A key whose layer is above the root gets a new root of its own, and the cut runs down through every layer under it. `img/bee.jpg` in the ten-key tree shows the result. Without that key, `doc/note.md` and `img/elk.jpg` share one layer 1 node, and `doc/plan.md`, `img/cat.jpg` and `img/dog.jpg` share one layer 0 node.

Deleting reverses a cut. Removing a key that had a child on each side merges those two children back into one node, and that merge repeats down the tree. A root left holding a single pointer and no keys is dropped, and the node below becomes the root. After a delete the tree is the one those keys would have produced if the deleted key had never been written.

## What a node looks like on disk

A node is one small CBOR block. It has a left pointer and a list of entries, and each entry is a key, the CID of its value, and the pointer that follows it. The layer 1 node holding `img/elk.jpg` in the ten-key tree is:

```
l: CID of the node [img/cat.jpg, img/dog.jpg]
e:
  - p: 0   k: "img/elk.jpg"   v: CID of its value   t: CID of the node [img/fox.jpg, log/feb.txt]
```

Neighbouring keys often share a prefix, so each entry stores only what differs from the key before it. `p` is the number of bytes shared with the previous key and `k` is the rest. In the node holding `img/cat.jpg` and `img/dog.jpg`:

```
e:
  - p: 0   k: "img/cat.jpg"
  - p: 4   k: "dog.jpg"          "img/" comes from the key before
```

A node does not record its layer. A reader works it out by hashing the node's first key.

Keys are compared byte by byte. A key can be any non-empty UTF-8 string of up to 1,024 bytes with no NUL byte, which matches S3's limit on object key length.

## Listing in order

Reading the tree from left to right, going down into each pointer before the key that follows it, visits every key in sorted order. A walk can start at any key: it descends to the first key at or after the starting point, as a lookup does, and continues from there.

This is how Ingot answers `ListObjects`. The walk starts at the prefix, or just past the marker when a listing continues, and stops at the first key outside the prefix. S3 returns keys in byte order, which is the tree's order, so no sorting is needed.

## How Ingot uses it

![A bucket's root in Postgres points at the bucket tree, whose values are object manifests or object leaves with their own smaller trees](./mst-diagrams/mst-ingot.svg)

**One tree per bucket.** The key is the object key. The value is the CID of a block describing the object. For a key with one version that block is the object manifest: size, digest, headers, and the list of body blobs stored on Forge. A key that has older versions, or a lock or tags on a version, points at an object leaf, which holds the current version and the roots of two smaller trees.

**Smaller trees for versions.** The prev tree holds a key's older versions, and the state tree holds per-version locks and tags. Both are the same data structure in the same block store. Their keys are the version's sequence number, inverted and written as 16 hex digits, so a newer version has a smaller key and a forward walk returns the newest version first. See [S3 versioning](./s3-versioning.md) for the details.

**Postgres holds the root.** The tree's blocks never change, so the only thing that changes when a bucket is written is which root is current. Postgres stores that one CID per bucket in `buckets.root_cid`.

**A write is three steps.**

1. Load the tree at the current root and apply the change in memory. Nothing is stored yet, and only the nodes on the path to the key are read.
2. Ask the new tree for its root CID. This serializes the new nodes from the bottom up and appends them, with the new value block, to the bucket's local log in one synced write. Unchanged nodes already have a CID and are skipped.
3. Move the bucket's root in Postgres from the old CID to the new one. The update only applies if the root is still the one the write started from. If it has moved, the write runs again from the current root.

Each bucket takes its writes one at a time, so the retry in step 3 is rare.

**Blocks go to Forge.** The local log is sealed into segments and shipped to the bucket's Forge space. Only the blocks a write created are shipped. Because every block is named by its hash, a block read back from the network can be checked before it is used, and the whole bucket can be read starting from one CID.

**Old nodes stay.** A write leaves behind the nodes it replaced. Nothing collects them today, so the catalog on Forge grows with the number of writes as well as the number of objects.

## Comparing two roots

Two trees that share a subtree hold the same CID for it. To find what differs between two roots, walk both together and skip any pair of pointers that are equal. The work is proportional to the number of differences and the depth of the tree, whatever the size of the bucket. The `mst` package has this as `DiffTrees`. Nothing in Ingot calls it yet.

## Summary

| Property | Merkle search tree as Ingot uses it |
| --- | --- |
| What it stores | A sorted map from object key to the CID of a value block |
| Layer of a key | Leading zero bits of the key's SHA-256, counted in pairs |
| Shape | Fixed by the set of keys. Insertion order has no effect |
| Depth | About log₄(n) layers: about 10 for a million keys |
| Lookup | Reads one node per layer |
| Write | Writes one new node per layer, more when a higher-layer key cuts nodes in two |
| Listing | An in-order walk from any starting key |
| Identity of a bucket | The root CID, held in Postgres and moved by a guarded update |
| Node format | A CBOR block: a left pointer, then entries of prefix-compressed key, value CID and right pointer |
| Keys | Non-empty UTF-8, up to 1,024 bytes, no NUL |
| Replaced nodes | Kept. There is no catalog garbage collection yet |

The code is in [`mst/`](../mst). It is a fork of the tree in [bluesky-social/indigo](https://github.com/bluesky-social/indigo/tree/main/mst), and the structure comes from the paper [Merkle Search Trees: Efficient State-Based CRDTs in Open Networks](https://hal.inria.fr/hal-02303490/document).
