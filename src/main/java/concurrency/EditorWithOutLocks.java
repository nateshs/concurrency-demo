package concurrency;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Operational Transformation (OT) — Collaborative Editing Without Locks
 *
 * WHY OT WAS NEEDED — THE LOCKING PROBLEM:
 * -----------------------------------------
 * Naive approach — lock the document while editing:
 *   User A edits line 1 → lock line 1 → User B waits
 *   User B edits line 1 → lock line 1 → User A waits
 *
 * At Google scale — millions of concurrent users
 * Locking is a non starter:
 *   Latency     — user waits for lock, feels laggy
 *   Throughput  — serialized edits, one at a time
 *   Deadlock    — distributed locks across data centers impossible
 *   Availability — lock server down = no one can edit
 *
 * NAIVE ALTERNATIVE — LAST WRITE WINS:
 * -------------------------------------
 *   Document: "Hello World"
 *   User A: changes to "Hello Java"
 *   User B: changes to "Hello Python"
 *   Last write wins → "Hello Python"
 *   User A's edit is silently lost — UNACCEPTABLE
 *
 * OT INSIGHT — MODEL EDITS AS OPERATIONS NOT STATES:
 * ---------------------------------------------------
 * Instead of sending new state ("Hello Java")
 * Send what CHANGED:
 *   User A: INSERT "Java"   at position 6
 *   User B: INSERT "Python" at position 6
 *
 * Server can now TRANSFORM one operation against the other
 * Both edits preserved, no lock needed
 *
 * OPTIMISTIC CONCURRENCY — same philosophy as:
 * --------------------------------------------
 *   StampedLock optimistic read — read first, validate after
 *   Database version columns    — read, check version, retry if changed
 *   Git merge                   — apply changes, detect conflict, resolve
 *   Blockchain                  — each transaction is an operation,
 *                                 consensus decides order
 *
 * HOW OT WORKS — THE SERVER ALGORITHM:
 * -------------------------------------
 *   1. Server receives concurrent operations from multiple clients
 *   2. Server assigns GLOBAL SEQUENCE NUMBER to each (total order)
 *   3. Server applies first operation as-is
 *   4. Server TRANSFORMS subsequent operations against applied ones
 *   5. Broadcasts transformed operations to all clients
 *   6. All clients converge to same final state
 *
 * THE AMBIGUITY PROBLEM — same position, same time:
 * --------------------------------------------------
 *   User A: INSERT "X" at position 5
 *   User B: INSERT "Y" at position 5
 *
 *   Server processes A first → "HelloXY"
 *   Server processes B first → "HelloYX"
 *   Different results depending on network timing
 *
 * SOLUTION — DETERMINISTIC TIEBREAKING:
 * --------------------------------------
 *   Every operation carries:
 *     userId          — "userA", "userB"
 *     clientTimestamp — when client sent it
 *     sequenceNumber  — server assigned, globally ordered
 *
 *   Server assigns sequence number the moment it receives operation
 *   Always processed in sequence order — deterministic
 *   Same result on ALL clients always
 *
 *   If timestamps equal → userId alphabetical order
 *   "userA" < "userB" → A always goes first
 *   Convergence mathematically guaranteed
 *
 * OT WEAKNESS — NEEDS CENTRAL SERVER:
 * ------------------------------------
 *   Without central server:
 *     Client A thinks A goes first
 *     Client B thinks B goes first
 *     They diverge forever
 *
 *   Central server = single point of failure
 *   Single point of ordering = bottleneck
 *   This is why CRDT was invented
 *
 * CLIENT EXPERIENCE — WHY IT FEELS INSTANT:
 * ------------------------------------------
 *   1. Optimistic local apply
 *      Your edit applied instantly on YOUR screen
 *      No waiting for server confirmation
 *
 *   2. Server reconciliation in background
 *      Server transforms all concurrent ops
 *      Sends back authoritative version
 *      Your screen silently syncs
 *
 *   That cursor jump you see in Google Docs
 *   IS the reconciliation happening in real time
 *
 * CRDT — THE EVOLUTION BEYOND OT:
 * --------------------------------
 *   OT requires central server to order operations
 *   CRDT = Conflict free Replicated Data Type
 *
 *   Each operation designed to be:
 *     Commutative  — A then B = B then A (order doesn't matter)
 *     Associative  — (A+B)+C = A+(B+C)
 *     Idempotent   — applying same op twice = same as once
 *
 *   Result: any order of operations converges to same state
 *   No server needed to coordinate
 *   Works offline, syncs when reconnected
 *
 *   CRDT solves same position conflict differently:
 *     Instead of positions (which shift), assign each character
 *     a UNIQUE GLOBAL ID that never changes
 *     Tiebreak by userId alphabetically
 *     Order independent — always converges to same result
 *
 * OT vs CRDT:
 * -----------
 *   OT:
 *     Needs central server     — single point of failure
 *     Cannot work offline      — needs server to order ops
 *     High complexity          — hard to prove correct
 *     Used by Google Docs
 *
 *   CRDT:
 *     No central server        — fully distributed
 *     Works offline            — sync when reconnected
 *     Mathematical proof       — correct by design
 *     Higher memory overhead   — character IDs stored forever
 *     Used by Figma, Notion, Apple Notes
 *
 *   Industry moving from OT → CRDT for this reason
 *
 * WHERE ELSE OT PHILOSOPHY IS USED:
 * ----------------------------------
 *   Git           — branch edits = operations, merge = transform
 *   Database OCC  — optimistic concurrency control, version columns
 *   JSON Patch    — send operations not full object state
 *   Event sourcing — store operations (events), replay for state
 *   Blockchain    — transactions are operations, consensus orders them
 *
 * PESSIMISTIC vs OPTIMISTIC — staff engineer mental model:
 * --------------------------------------------------------
 *   Pessimistic — lock before you act
 *                 safe but slow, doesn't scale
 *                 synchronized, ReentrantLock, ReadWriteLock
 *
 *   Optimistic  — act first, detect conflict later
 *                 fast, scales, right answer at scale
 *                 OT, CRDT, StampedLock, database version columns
 *
 *   At scale optimistic always wins
 *   Pessimistic locking = serialization = kills throughput
 */
public class EditorWithOutLocks {

    // =========================================================================
    // PART 1 — OPERATIONAL TRANSFORMATION
    // =========================================================================

    enum OperationType { INSERT, DELETE }

    /**
     * Operation — models a single edit as a transformation
     *
     * Key insight: instead of sending new document state
     * send WHAT CHANGED and WHERE
     * Server can then transform against concurrent operations
     */
    static class Operation {
        OperationType type;
        int position;       // where in document
        String text;        // what to insert (INSERT only)
        int length;         // how many chars to delete (DELETE only)
        String userId;      // who made this edit — for tiebreaking
        long sequenceNumber; // server assigned — global total order

        static Operation insert(int position, String text, String userId) {
            Operation op = new Operation();
            op.type = OperationType.INSERT;
            op.position = position;
            op.text = text;
            op.userId = userId;
            return op;
        }

        static Operation delete(int position, int length, String userId) {
            Operation op = new Operation();
            op.type = OperationType.DELETE;
            op.position = position;
            op.length = length;
            op.userId = userId;
            return op;
        }

        @Override
        public String toString() {
            if (type == OperationType.INSERT)
                return "INSERT(pos=" + position + " text='" + text
                        + "' user=" + userId + " seq=" + sequenceNumber + ")";
            return "DELETE(pos=" + position + " len=" + length
                    + " user=" + userId + " seq=" + sequenceNumber + ")";
        }
    }

    /**
     * Apply operation to document string
     * Pure function — returns new string, does not mutate
     */
    static String apply(String doc, Operation op) {
        if (op.type == OperationType.INSERT) {
            return doc.substring(0, op.position)
                    + op.text
                    + doc.substring(op.position);
        } else {
            int end = Math.min(op.position + op.length, doc.length());
            return doc.substring(0, op.position) + doc.substring(end);
        }
    }

    /**
     * Transform operation B against operation A
     *
     * A was applied to document first
     * B was written against the ORIGINAL document
     * B's position must be adjusted to account for A's changes
     *
     * RULES:
     * ------
     * INSERT vs INSERT:
     *   A inserted BEFORE B → shift B right by A's length
     *   A inserted AFTER  B → B unchanged
     *   A inserted AT B's position → tiebreak by userId alphabetically
     *     ensures deterministic result regardless of arrival order
     *
     * DELETE vs INSERT:
     *   A deleted BEFORE B → shift B left by deleted length
     *   A deleted AFTER  B → B unchanged
     *   A deleted AT B's position → B shifts to deletion point
     *
     * INSERT vs DELETE:
     *   A inserted BEFORE B → shift B right by A's length
     *   A inserted AFTER  B → B unchanged
     *
     * DELETE vs DELETE:
     *   A deleted BEFORE B → shift B left by A's length
     *   A deleted region overlaps B → adjust B to non overlapping position
     */
    static Operation transform(Operation b, Operation a) {

        if (a.type == OperationType.INSERT && b.type == OperationType.INSERT) {
            if (a.position < b.position) {
                // A inserted before B — shift B right
                return Operation.insert(b.position + a.text.length(), b.text, b.userId);
            } else if (a.position == b.position) {
                /*
                 * Same position — tiebreak by userId alphabetically
                 * This is the deterministic ordering that guarantees convergence
                 * "userA" < "userB" → A goes first → B shifts right
                 * Same result regardless of which server receives first
                 */
                if (a.userId.compareTo(b.userId) < 0) {
                    return Operation.insert(b.position + a.text.length(), b.text, b.userId);
                }
                return b; // B has priority, position unchanged
            }
            return b; // A inserted after B, no adjustment
        }

        if (a.type == OperationType.DELETE && b.type == OperationType.INSERT) {
            if (a.position < b.position) {
                // A deleted before B — shift B left by deleted amount
                // but never go before deletion point
                return Operation.insert(
                        Math.max(a.position, b.position - a.length), b.text, b.userId);
            }
            return b; // A deleted after B, no adjustment
        }

        if (a.type == OperationType.INSERT && b.type == OperationType.DELETE) {
            if (a.position <= b.position) {
                // A inserted before B — shift B right
                return Operation.delete(b.position + a.text.length(), b.length, b.userId);
            }
            return b; // A inserted after B, no adjustment
        }

        if (a.type == OperationType.DELETE && b.type == OperationType.DELETE) {
            if (a.position < b.position) {
                // A deleted before B — shift B left
                return Operation.delete(
                        Math.max(a.position, b.position - a.length), b.length, b.userId);
            }
            return b; // A deleted after or at B, no adjustment
        }

        return b;
    }

    /**
     * OTServer — central server that orders and transforms operations
     *
     * WHY CENTRAL SERVER IS REQUIRED FOR OT:
     * ----------------------------------------
     * Without it:
     *   Client A thinks A goes first → result "HelloXY"
     *   Client B thinks B goes first → result "HelloYX"
     *   They diverge forever
     *
     * Server assigns GLOBAL SEQUENCE NUMBER
     * Everyone agrees on order
     * Convergence guaranteed
     *
     * This central dependency is OT's fundamental weakness
     * Single point of failure, single point of ordering
     */
    static class OTServer {
        private String document;
        private List<Operation> history = new ArrayList<>();

        /*
         * Sequence counter — server assigned, globally ordered
         * AtomicLong — thread safe increment without locking
         * Each operation gets unique monotonically increasing number
         */
        private AtomicLong sequenceCounter = new AtomicLong(0);

        OTServer(String initialDocument) {
            this.document = initialDocument;
        }

        /**
         * Receive operation from client
         * Transform against all operations applied since client's last sync
         * Apply transformed operation to document
         * Broadcast to all clients
         */
        synchronized String receive(Operation clientOp) {
            /*
             * Assign global sequence number
             * This is the moment of total ordering
             * Two ops arriving simultaneously — one gets N, other gets N+1
             * Deterministic from this point forward
             */
            clientOp.sequenceNumber = sequenceCounter.incrementAndGet();

            System.out.println("\nServer received: " + clientOp);
            System.out.println("Document before: '" + document + "'");

            /*
             * Transform incoming operation against all operations
             * that were applied AFTER the client's last known state
             *
             * Client wrote op against old document version
             * Each applied operation may have shifted positions
             * Must transform against each one in sequence order
             */
            Operation transformed = clientOp;
            for (Operation applied : history) {
                if (applied.sequenceNumber < clientOp.sequenceNumber) {
                    transformed = transform(transformed, applied);
                }
            }

            // apply transformed operation to current document
            document = apply(document, transformed);
            history.add(clientOp);

            System.out.println("Applied (transformed): " + transformed);
            System.out.println("Document after : '" + document + "'");

            return document;
        }

        String getDocument() { return document; }
    }

    // =========================================================================
    // PART 2 — CRDT (Conflict free Replicated Data Type)
    // =========================================================================

    /**
     * CRDT Character — the key innovation over OT
     *
     * OT uses POSITIONS which shift as text changes
     * This is the root cause of all transform complexity
     *
     * CRDT uses UNIQUE IDs that never change
     * Each character has a globally unique identity
     * Ordering determined by ID, not position
     *
     * Properties that make CRDT work:
     *   Commutative — INSERT(A) then INSERT(B) = INSERT(B) then INSERT(A)
     *   Idempotent  — INSERT(A) twice = INSERT(A) once
     *   Associative — grouping of operations doesn't matter
     *
     * Result: any order of receiving operations → same final document
     * No server needed to coordinate order
     */
    static class CRDTChar {
        /*
         * Unique ID = (userId, timestamp)
         * userId    — who created this character
         * timestamp — when it was created (logical clock)
         *
         * Together they form a globally unique identifier
         * No two characters ever have same ID
         * ID never changes — unlike position which shifts
         */
        String id;
        char value;
        String userId;
        long timestamp;

        /*
         * previousId — ID of character this was inserted AFTER
         * This creates a linked list of characters
         * Deletion = mark as deleted (tombstone), never remove
         * Tombstones preserve ID references for future inserts
         */
        String previousId;
        boolean deleted; // tombstone — deleted but ID preserved

        CRDTChar(String userId, long timestamp, char value, String previousId) {
            this.id = userId + ":" + timestamp; // globally unique
            this.userId = userId;
            this.timestamp = timestamp;
            this.value = value;
            this.previousId = previousId;
            this.deleted = false;
        }

        @Override
        public String toString() {
            return (deleted ? "[" + value + "]" : String.valueOf(value))
                    + "(id=" + id + ")";
        }
    }

    /**
     * CRDTDocument — append only, order independent
     *
     * Each client maintains full document replica
     * Operations applied in any order converge to same state
     * No server coordination required
     *
     * SAME POSITION CONFLICT:
     * -----------------------
     * OT  — server assigns sequence number, tiebreak by userId
     * CRDT — character IDs include userId, sort alphabetically
     *         "userA:100" < "userB:100" → userA's char comes first
     *         Deterministic regardless of arrival order
     *         No server needed
     *
     * OFFLINE SUPPORT:
     * ----------------
     * User edits offline → operations queued locally
     * Reconnect → broadcast all queued ops
     * Other clients receive ops in any order
     * All converge to same state — CRDT guarantees it
     */
    static class CRDTDocument {
        /*
         * Characters stored as list with unique IDs
         * Order maintained by previousId references (linked list)
         * Deleted chars kept as tombstones — never removed
         * Tombstones needed so future inserts can reference them
         */
        private List<CRDTChar> chars = new ArrayList<>();
        private String clientId;
        private long logicalClock = 0;

        // root sentinel — all insertions at start reference this
        private static final String ROOT_ID = "ROOT";

        CRDTDocument(String clientId) {
            this.clientId = clientId;
        }

        /**
         * Insert character after the character with given previousId
         * Returns the new CRDTChar — broadcast this to all other clients
         */
        CRDTChar localInsert(String previousId, char value) {
            logicalClock++;
            CRDTChar newChar = new CRDTChar(clientId, logicalClock, value, previousId);
            integrate(newChar);
            return newChar; // broadcast to all other clients
        }

        /**
         * Delete character with given id
         * Tombstone — mark deleted but NEVER remove from list
         * Returns the deleted char — broadcast to all other clients
         */
        CRDTChar localDelete(String id) {
            for (CRDTChar c : chars) {
                if (c.id.equals(id)) {
                    c.deleted = true;
                    return c;
                }
            }
            return null;
        }

        /**
         * Integrate remote operation — from another client
         * Called when receiving broadcast from server or peer
         *
         * This is where CRDT magic happens:
         * Operation may arrive out of order
         * May arrive multiple times (idempotent)
         * Result is always same as if operations arrived in order
         */
        void remoteInsert(CRDTChar remoteChar) {
            // idempotent — if already have this char, skip
            for (CRDTChar c : chars) {
                if (c.id.equals(remoteChar.id)) return;
            }
            integrate(remoteChar);
        }

        void remoteDelete(String id) {
            for (CRDTChar c : chars) {
                if (c.id.equals(id)) {
                    c.deleted = true; // idempotent — deleting twice = deleted once
                    return;
                }
            }
        }

        /**
         * Integrate new character into correct position
         *
         * Find previousId in list
         * Insert new char after it
         *
         * SAME POSITION TIEBREAK:
         * If two chars have same previousId (concurrent inserts at same position)
         * Sort by id alphabetically — "userA:100" < "userB:100"
         * userA's char comes first — deterministic across all clients
         * No server needed for this decision
         */
        private void integrate(CRDTChar newChar) {
            int insertPos = chars.size(); // default to end

            for (int i = 0; i < chars.size(); i++) {
                CRDTChar c = chars.get(i);

                if (c.id.equals(newChar.previousId)) {
                    /*
                     * Found previous char
                     * Check if next chars have same previousId (concurrent inserts)
                     * If so, use ID comparison for deterministic ordering
                     */
                    insertPos = i + 1;
                    // look ahead for concurrent inserts at same position
                    while (insertPos < chars.size()
                            && chars.get(insertPos).previousId.equals(newChar.previousId)
                            && chars.get(insertPos).id.compareTo(newChar.id) < 0) {
                        insertPos++; // existing char has priority, move past it
                    }
                    break;
                }
            }

            chars.add(insertPos, newChar);
        }

        /**
         * Render document — skip tombstones
         * Tombstones invisible to user but preserved for ID references
         */
        String render() {
            StringBuilder sb = new StringBuilder();
            for (CRDTChar c : chars) {
                if (!c.deleted) sb.append(c.value);
            }
            return sb.toString();
        }

        void printState() {
            System.out.println(clientId + " chars (tombstones in []): " + chars);
            System.out.println(clientId + " rendered: '" + render() + "'");
        }
    }

    // =========================================================================
    // DEMO
    // =========================================================================

    public static void main(String[] args) {

        // =====================================================================
        // DEMO 1 — OT: two users editing same position
        // =====================================================================
        System.out.println("=== OT DEMO: Two users editing same position ===\n");

        OTServer server = new OTServer("Hello World");

        /*
         * User A and User B both want to insert at position 6
         * Written against original document "Hello World"
         * Arrive at server simultaneously
         * Server assigns sequence numbers, transforms, applies
         */
        Operation opA = Operation.insert(6, "Java ", "userA");
        Operation opB = Operation.insert(6, "Python ", "userB");

        // server receives A first (sequence=1), then B (sequence=2)
        server.receive(opA);
        server.receive(opB);

        /*
         * Expected:
         *   Apply A → "Hello Java World"
         *   Transform B against A → INSERT "Python " at position 11
         *   Apply transformed B → "Hello Java Python World"
         *   Both edits preserved, deterministic order
         */

        // =====================================================================
        // DEMO 2 — OT: concurrent delete and insert
        // =====================================================================
        System.out.println("\n=== OT DEMO: Concurrent delete and insert ===\n");

        OTServer server2 = new OTServer("Hello World");

        // User A deletes "World" (positions 6-10)
        Operation deleteOp = Operation.delete(6, 5, "userA");
        // User B inserts inside "World" — position 8
        Operation insertOp = Operation.insert(8, "Beautiful ", "userB");

        server2.receive(deleteOp);
        server2.receive(insertOp);

        // =====================================================================
        // DEMO 3 — CRDT: same position, no server needed
        // =====================================================================
        System.out.println("\n=== CRDT DEMO: Two clients, no server, same position ===\n");

        /*
         * Two independent clients — no server coordination
         * Both insert at same position concurrently
         * Both converge to same result via ID tiebreaking
         */
        CRDTDocument clientA = new CRDTDocument("userA");
        CRDTDocument clientB = new CRDTDocument("userB");

        // both clients start with "Hi"
        // manually set up initial state
        CRDTChar h = new CRDTChar("root", 0, 'H', "ROOT");
        CRDTChar i = new CRDTChar("root", 1, 'i', h.id);
        clientA.chars.add(h); clientA.chars.add(i);
        clientB.chars.add(new CRDTChar("root", 0, 'H', "ROOT"));
        clientB.chars.add(new CRDTChar("root", 1, 'i', h.id));

        System.out.println("Initial state:");
        clientA.printState();

        /*
         * Both clients insert at same position (after 'H') concurrently
         * userA inserts 'X', userB inserts 'Y'
         * No server — clients exchange operations directly (P2P or eventual)
         */
        CRDTChar charX = clientA.localInsert(h.id, 'X'); // userA inserts 'X' after 'H'
        CRDTChar charY = clientB.localInsert(h.id, 'Y'); // userB inserts 'Y' after 'H'

        System.out.println("\nAfter local inserts:");
        clientA.printState();
        clientB.printState();

        /*
         * Exchange operations — order doesn't matter
         * clientA receives clientB's insert
         * clientB receives clientA's insert
         *
         * Tiebreak: "userA:1" < "userB:1" alphabetically
         * userA's 'X' comes before userB's 'Y'
         * Both clients converge to "HXYi"
         */
        System.out.println("\nAfter syncing (exchanging operations):");
        clientA.remoteInsert(charY);
        clientB.remoteInsert(charX);

        clientA.printState();
        clientB.printState();

        /*
         * DEMO 4 — CRDT offline then sync
         * userA edits offline, syncs later
         * Order of receiving doesn't matter — same result
         */
        System.out.println("\n=== CRDT DEMO: Offline edit then sync ===\n");

        CRDTDocument online = new CRDTDocument("userOnline");
        CRDTDocument offline = new CRDTDocument("userOffline");

        // shared initial state "AB"
        CRDTChar a = new CRDTChar("root", 0, 'A', "ROOT");
        CRDTChar b = new CRDTChar("root", 1, 'B', a.id);
        online.chars.add(a); online.chars.add(b);
        offline.chars.add(new CRDTChar("root", 0, 'A', "ROOT"));
        offline.chars.add(new CRDTChar("root", 1, 'B', a.id));

        // online user inserts 'X' between A and B
        CRDTChar charOnline = online.localInsert(a.id, 'X');
        System.out.println("Online user inserts X:");
        online.printState();

        // offline user (no internet) inserts 'Z' between A and B
        CRDTChar charOffline = offline.localInsert(a.id, 'Z');
        System.out.println("\nOffline user inserts Z (no internet):");
        offline.printState();

        // offline user reconnects — exchange operations
        System.out.println("\nAfter sync:");
        online.remoteInsert(charOffline);
        offline.remoteInsert(charOnline);

        online.printState();
        offline.printState();

        /*
         * Both converge to same result
         * "userOffline" < "userOnline" alphabetically
         * Z comes before X
         * Final: "AZXi" — deterministic, no server needed
         */
    }
}