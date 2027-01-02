---- MODULE MorphekvSyncWal ----
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
    Nodes,
    Values,
    MaxWall,
    MaxLog,
    MaxInFlight

VARIABLES
    physClock,
    hlcWall,
    hlcLog,
    memVal,
    memTomb,
    memHasHlc,
    memHlcWall,
    memHlcLog,
    memHlcNode,
    walDirty,
    walDurableVal,
    walDurableTomb,
    walDurableHasHlc,
    walDurableHlcWall,
    walDurableHlcLog,
    walDurableHlcNode,
    inFlight,
    durableTombCommitted,
    durableTombWall,
    durableTombLog,
    durableTombNode,
    maxCommittedHasHlc,
    maxCommittedWall,
    maxCommittedLog,
    maxCommittedNode,
    maxCommittedVal,
    maxCommittedTomb

vars == <<
    physClock, hlcWall, hlcLog,
    memVal, memTomb, memHasHlc, memHlcWall, memHlcLog, memHlcNode,
    walDirty,
    walDurableVal, walDurableTomb, walDurableHasHlc,
    walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
    inFlight,
    durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
    maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
    maxCommittedNode, maxCommittedVal, maxCommittedTomb
>>

HlcGt(w1, l1, w2, l2) ==
    (w1 > w2) \/ (w1 = w2 /\ l1 > l2)

HlcGeq(w1, l1, w2, l2) ==
    (w1 > w2) \/ (w1 = w2 /\ l1 >= l2)

TsGt(w1, l1, n1, w2, l2, n2) ==
    (w1 > w2) \/ (w1 = w2 /\ l1 > l2) \/ (w1 = w2 /\ l1 = l2 /\ n1 > n2)

TsEq(w1, l1, n1, w2, l2, n2) ==
    (w1 = w2) /\ (l1 = l2) /\ (n1 = n2)

TsGeq(w1, l1, n1, w2, l2, n2) ==
    TsGt(w1, l1, n1, w2, l2, n2) \/ TsEq(w1, l1, n1, w2, l2, n2)

HlcStepSend(oldW, oldL, phys) ==
    IF phys > oldW THEN [w |-> phys, l |-> 0]
    ELSE IF oldL >= MaxLog THEN [w |-> oldW + 1, l |-> 0]
    ELSE [w |-> oldW, l |-> oldL + 1]

HlcStepRecv(oldW, oldL, msgW, msgL, phys) ==
    LET maxW == IF msgW >= oldW /\ msgW >= phys THEN msgW
                ELSE IF oldW >= phys THEN oldW
                ELSE phys
    IN IF maxW = oldW /\ maxW = msgW THEN
           LET baseL == IF msgL > oldL THEN msgL ELSE oldL
           IN IF baseL >= MaxLog THEN [w |-> maxW + 1, l |-> 0]
              ELSE [w |-> maxW, l |-> baseL + 1]
       ELSE IF maxW = oldW THEN
           IF oldL >= MaxLog THEN [w |-> maxW + 1, l |-> 0]
           ELSE [w |-> maxW, l |-> oldL + 1]
       ELSE IF maxW = msgW THEN
           IF msgL >= MaxLog THEN [w |-> maxW + 1, l |-> 0]
           ELSE [w |-> maxW, l |-> msgL + 1]
       ELSE
           [w |-> maxW, l |-> 0]

Init ==
    /\ physClock = [n \in Nodes |-> 0]
    /\ hlcWall = [n \in Nodes |-> 0]
    /\ hlcLog = [n \in Nodes |-> 0]
    /\ memVal = [n \in Nodes |-> 0]
    /\ memTomb = [n \in Nodes |-> FALSE]
    /\ memHasHlc = [n \in Nodes |-> FALSE]
    /\ memHlcWall = [n \in Nodes |-> 0]
    /\ memHlcLog = [n \in Nodes |-> 0]
    /\ memHlcNode = [n \in Nodes |-> 0]
    /\ walDirty = [n \in Nodes |-> FALSE]
    /\ walDurableVal = [n \in Nodes |-> 0]
    /\ walDurableTomb = [n \in Nodes |-> FALSE]
    /\ walDurableHasHlc = [n \in Nodes |-> FALSE]
    /\ walDurableHlcWall = [n \in Nodes |-> 0]
    /\ walDurableHlcLog = [n \in Nodes |-> 0]
    /\ walDurableHlcNode = [n \in Nodes |-> 0]
    /\ inFlight = {}
    /\ durableTombCommitted = [n \in Nodes |-> FALSE]
    /\ durableTombWall = [n \in Nodes |-> 0]
    /\ durableTombLog = [n \in Nodes |-> 0]
    /\ durableTombNode = [n \in Nodes |-> 0]
    /\ maxCommittedHasHlc = FALSE
    /\ maxCommittedWall = 0
    /\ maxCommittedLog = 0
    /\ maxCommittedNode = 0
    /\ maxCommittedVal = 0
    /\ maxCommittedTomb = FALSE

LocalPut(n, v) ==
    LET nxt == HlcStepSend(hlcWall[n], hlcLog[n], physClock[n])
    IN /\ nxt.w <= MaxWall
       /\ hlcWall' = [hlcWall EXCEPT ![n] = nxt.w]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = nxt.l]
       /\ memVal' = [memVal EXCEPT ![n] = v]
       /\ memTomb' = [memTomb EXCEPT ![n] = FALSE]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = TRUE]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = nxt.w]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = nxt.l]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = n]
       /\ walDirty' = [walDirty EXCEPT ![n] = TRUE]
       /\ UNCHANGED <<
            physClock,
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

LocalDelete(n) ==
    LET nxt == HlcStepSend(hlcWall[n], hlcLog[n], physClock[n])
    IN /\ nxt.w <= MaxWall
       /\ hlcWall' = [hlcWall EXCEPT ![n] = nxt.w]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = nxt.l]
       /\ memVal' = [memVal EXCEPT ![n] = 0]
       /\ memTomb' = [memTomb EXCEPT ![n] = TRUE]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = TRUE]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = nxt.w]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = nxt.l]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = n]
       /\ walDirty' = [walDirty EXCEPT ![n] = TRUE]
       /\ UNCHANGED <<
            physClock,
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

PersistWalState(n) ==
    LET isNewerTomb ==
            memHasHlc[n] /\ memTomb[n] /\
            (~durableTombCommitted[n] \/
             TsGt(memHlcWall[n], memHlcLog[n], memHlcNode[n],
                  durableTombWall[n], durableTombLog[n], durableTombNode[n]))
        isNewerGlobal ==
            memHasHlc[n] /\
            (~maxCommittedHasHlc \/
             TsGt(memHlcWall[n], memHlcLog[n], memHlcNode[n],
                  maxCommittedWall, maxCommittedLog, maxCommittedNode))
    IN /\ walDirty' = [walDirty EXCEPT ![n] = FALSE]
       /\ walDurableVal' = [walDurableVal EXCEPT ![n] = memVal[n]]
       /\ walDurableTomb' = [walDurableTomb EXCEPT ![n] = memTomb[n]]
       /\ walDurableHasHlc' = [walDurableHasHlc EXCEPT ![n] = memHasHlc[n]]
       /\ walDurableHlcWall' = [walDurableHlcWall EXCEPT ![n] = memHlcWall[n]]
       /\ walDurableHlcLog' = [walDurableHlcLog EXCEPT ![n] = memHlcLog[n]]
       /\ walDurableHlcNode' = [walDurableHlcNode EXCEPT ![n] = memHlcNode[n]]
       /\ durableTombCommitted' = [durableTombCommitted EXCEPT ![n] = IF isNewerTomb THEN TRUE ELSE @]
       /\ durableTombWall' = [durableTombWall EXCEPT ![n] = IF isNewerTomb THEN memHlcWall[n] ELSE @]
       /\ durableTombLog' = [durableTombLog EXCEPT ![n] = IF isNewerTomb THEN memHlcLog[n] ELSE @]
       /\ durableTombNode' = [durableTombNode EXCEPT ![n] = IF isNewerTomb THEN memHlcNode[n] ELSE @]
       /\ maxCommittedHasHlc' = IF isNewerGlobal THEN TRUE ELSE maxCommittedHasHlc
       /\ maxCommittedWall' = IF isNewerGlobal THEN memHlcWall[n] ELSE maxCommittedWall
       /\ maxCommittedLog' = IF isNewerGlobal THEN memHlcLog[n] ELSE maxCommittedLog
       /\ maxCommittedNode' = IF isNewerGlobal THEN memHlcNode[n] ELSE maxCommittedNode
       /\ maxCommittedVal' = IF isNewerGlobal THEN memVal[n] ELSE maxCommittedVal
       /\ maxCommittedTomb' = IF isNewerGlobal THEN memTomb[n] ELSE maxCommittedTomb
       /\ UNCHANGED <<
            physClock, hlcWall, hlcLog,
            memVal, memTomb, memHasHlc, memHlcWall, memHlcLog, memHlcNode,
            inFlight
          >>

FlushWal(n) ==
    /\ walDirty[n]
    /\ PersistWalState(n)

CompactWal(n) ==
    /\ (walDirty[n] \/ walDurableHasHlc[n])
    /\ PersistWalState(n)

CrashAndRecover(n) ==
    LET nxt == IF walDurableHasHlc[n]
               THEN HlcStepRecv(0, 0, walDurableHlcWall[n], walDurableHlcLog[n], physClock[n])
               ELSE [w |-> physClock[n], l |-> 0]
    IN /\ nxt.w <= MaxWall
       /\ (walDirty[n] \/ walDurableHasHlc[n])
       /\ hlcWall' = [hlcWall EXCEPT ![n] = nxt.w]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = nxt.l]
       /\ memVal' = [memVal EXCEPT ![n] = walDurableVal[n]]
       /\ memTomb' = [memTomb EXCEPT ![n] = walDurableTomb[n]]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = walDurableHasHlc[n]]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = walDurableHlcWall[n]]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = walDurableHlcLog[n]]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = walDurableHlcNode[n]]
       /\ walDirty' = [walDirty EXCEPT ![n] = FALSE]
       /\ UNCHANGED <<
            physClock,
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

SendSync(src, dst) ==
    LET msg == [dst |-> dst,
                val |-> memVal[src],
                tomb |-> memTomb[src],
                wall |-> memHlcWall[src],
                log |-> memHlcLog[src],
                node |-> memHlcNode[src]]
    IN /\ src # dst
       /\ memHasHlc[src]
       /\ ~walDirty[src]
       /\ msg \notin inFlight
       /\ Cardinality(inFlight) < MaxInFlight
       /\ inFlight' = inFlight \cup {msg}
       /\ UNCHANGED <<
            physClock, hlcWall, hlcLog,
            memVal, memTomb, memHasHlc, memHlcWall, memHlcLog, memHlcNode,
            walDirty,
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

RecvSync(dst, msg) ==
    LET nxt == HlcStepRecv(hlcWall[dst], hlcLog[dst], msg.wall, msg.log, physClock[dst])
        shouldApply ==
            (~memHasHlc[dst]) \/
            TsGt(msg.wall, msg.log, msg.node,
                 memHlcWall[dst], memHlcLog[dst], memHlcNode[dst])
    IN /\ msg \in inFlight
       /\ msg.dst = dst
       /\ nxt.w <= MaxWall
       /\ hlcWall' = [hlcWall EXCEPT ![dst] = nxt.w]
       /\ hlcLog' = [hlcLog EXCEPT ![dst] = nxt.l]
       /\ memVal' = [memVal EXCEPT ![dst] = IF shouldApply THEN msg.val ELSE @]
       /\ memTomb' = [memTomb EXCEPT ![dst] = IF shouldApply THEN msg.tomb ELSE @]
       /\ memHasHlc' = [memHasHlc EXCEPT ![dst] = IF shouldApply THEN TRUE ELSE @]
       /\ memHlcWall' = [memHlcWall EXCEPT ![dst] = IF shouldApply THEN msg.wall ELSE @]
       /\ memHlcLog' = [memHlcLog EXCEPT ![dst] = IF shouldApply THEN msg.log ELSE @]
       /\ memHlcNode' = [memHlcNode EXCEPT ![dst] = IF shouldApply THEN msg.node ELSE @]
       /\ walDirty' = [walDirty EXCEPT ![dst] = IF shouldApply THEN TRUE ELSE @]
       /\ inFlight' = inFlight \ {msg}
       /\ UNCHANGED <<
            physClock,
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

DropMsg(msg) ==
    /\ msg \in inFlight
    /\ inFlight' = inFlight \ {msg}
    /\ UNCHANGED <<
         physClock, hlcWall, hlcLog,
         memVal, memTomb, memHasHlc, memHlcWall, memHlcLog, memHlcNode,
         walDirty,
         walDurableVal, walDurableTomb, walDurableHasHlc,
         walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
         durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
         maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
         maxCommittedNode, maxCommittedVal, maxCommittedTomb
       >>

TickPhysClock(n) ==
    /\ physClock[n] < MaxWall
    /\ physClock' = [physClock EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<
         hlcWall, hlcLog,
         memVal, memTomb, memHasHlc, memHlcWall, memHlcLog, memHlcNode,
         walDirty,
         walDurableVal, walDurableTomb, walDurableHasHlc,
         walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
         inFlight,
         durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
         maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
         maxCommittedNode, maxCommittedVal, maxCommittedTomb
       >>

Next ==
    \/ \E n \in Nodes, v \in Values : LocalPut(n, v)
    \/ \E n \in Nodes : LocalDelete(n)
    \/ \E n \in Nodes : FlushWal(n)
    \/ \E n \in Nodes : CompactWal(n)
    \/ \E n \in Nodes : CrashAndRecover(n)
    \/ \E src \in Nodes, dst \in Nodes : SendSync(src, dst)
    \/ \E msg \in inFlight : RecvSync(msg.dst, msg)
    \/ \E msg \in inFlight : DropMsg(msg)
    \/ \E n \in Nodes : TickPhysClock(n)

Spec == Init /\ [][Next]_vars

\* Finite-horizon TLC state-space constraint for fast exhaustive Loop B checking
\* while guaranteeing full reachability of:
\*  - exact causal Bug S2-A path (Put -> Sync -> Del -> Flush -> Crash -> Stale RecvSync = 6 ticks)
\*  - concurrent / reordered in-flight messages (MaxInFlight = 2)
\*  - cross-node physical clock skew and future-skew crash recovery (Bug S2-B)
ModelConstraint ==
    /\ (physClock[1] + physClock[2] <= 1)
    /\ (hlcWall[1] + hlcWall[2] <= 3)
    /\ LET ticks == (hlcWall[1] * (MaxLog + 1) + hlcLog[1]) +
                    (hlcWall[2] * (MaxLog + 1) + hlcLog[2])
       IN /\ ticks <= 6
          /\ (Cardinality(inFlight) <= 1 \/ ticks <= 4)
    /\ (\A n \in Nodes : memHasHlc[n] /\ ~memTomb[n] => memVal[n] = memHlcNode[n])

TypeOK ==
    /\ physClock \in [Nodes -> 0..MaxWall]
    /\ hlcWall \in [Nodes -> 0..MaxWall]
    /\ hlcLog \in [Nodes -> 0..MaxLog]
    /\ memVal \in [Nodes -> ({0} \cup Values)]
    /\ memTomb \in [Nodes -> BOOLEAN]
    /\ memHasHlc \in [Nodes -> BOOLEAN]
    /\ memHlcWall \in [Nodes -> 0..MaxWall]
    /\ memHlcLog \in [Nodes -> 0..MaxLog]
    /\ memHlcNode \in [Nodes -> ({0} \cup Nodes)]
    /\ walDirty \in [Nodes -> BOOLEAN]
    /\ walDurableVal \in [Nodes -> ({0} \cup Values)]
    /\ walDurableTomb \in [Nodes -> BOOLEAN]
    /\ walDurableHasHlc \in [Nodes -> BOOLEAN]
    /\ walDurableHlcWall \in [Nodes -> 0..MaxWall]
    /\ walDurableHlcLog \in [Nodes -> 0..MaxLog]
    /\ walDurableHlcNode \in [Nodes -> ({0} \cup Nodes)]
    /\ Cardinality(inFlight) <= MaxInFlight
    /\ \A m \in inFlight :
           /\ m.dst \in Nodes
           /\ m.val \in ({0} \cup Values)
           /\ m.tomb \in BOOLEAN
           /\ m.wall \in 0..MaxWall
           /\ m.log \in 0..MaxLog
           /\ m.node \in Nodes
    /\ durableTombCommitted \in [Nodes -> BOOLEAN]
    /\ durableTombWall \in [Nodes -> 0..MaxWall]
    /\ durableTombLog \in [Nodes -> 0..MaxLog]
    /\ durableTombNode \in [Nodes -> ({0} \cup Nodes)]
    /\ maxCommittedHasHlc \in BOOLEAN
    /\ maxCommittedWall \in 0..MaxWall
    /\ maxCommittedLog \in 0..MaxLog
    /\ maxCommittedNode \in ({0} \cup Nodes)
    /\ maxCommittedVal \in ({0} \cup Values)
    /\ maxCommittedTomb \in BOOLEAN

HlcMonotonicity ==
    \A n \in Nodes :
        /\ (memHasHlc[n] => HlcGeq(hlcWall[n], hlcLog[n], memHlcWall[n], memHlcLog[n]))
        /\ (walDurableHasHlc[n] => HlcGeq(hlcWall[n], hlcLog[n], walDurableHlcWall[n], walDurableHlcLog[n]))

NoTombstoneResurrection ==
    \A n \in Nodes :
        durableTombCommitted[n] =>
            /\ memHasHlc[n]
            /\ TsGeq(memHlcWall[n], memHlcLog[n], memHlcNode[n],
                     durableTombWall[n], durableTombLog[n], durableTombNode[n])
            /\ (TsEq(memHlcWall[n], memHlcLog[n], memHlcNode[n],
                     durableTombWall[n], durableTombLog[n], durableTombNode[n])
                => (memTomb[n] /\ memVal[n] = 0))

WalDurabilityPreservesHlc ==
    \A n \in Nodes :
        /\ (walDurableHasHlc[n] => walDurableHlcNode[n] \in Nodes)
        /\ ((walDurableTomb[n] \/ walDurableVal[n] # 0) => walDurableHasHlc[n])
        /\ (~walDirty[n] =>
               /\ memVal[n] = walDurableVal[n]
               /\ memTomb[n] = walDurableTomb[n]
               /\ memHasHlc[n] = walDurableHasHlc[n]
               /\ memHlcWall[n] = walDurableHlcWall[n]
               /\ memHlcLog[n] = walDurableHlcLog[n]
               /\ memHlcNode[n] = walDurableHlcNode[n])

StrongEventualConsistency ==
    /\ (\A n1, n2 \in Nodes :
           (memHasHlc[n1] /\ memHasHlc[n2] /\ ~walDirty[n1] /\ ~walDirty[n2]
            /\ TsEq(memHlcWall[n1], memHlcLog[n1], memHlcNode[n1],
                    memHlcWall[n2], memHlcLog[n2], memHlcNode[n2]))
           => (memVal[n1] = memVal[n2] /\ memTomb[n1] = memTomb[n2]))
    /\ (\A n \in Nodes :
           (maxCommittedHasHlc /\ memHasHlc[n]
            /\ TsEq(memHlcWall[n], memHlcLog[n], memHlcNode[n],
                    maxCommittedWall, maxCommittedLog, maxCommittedNode))
           => (memVal[n] = maxCommittedVal /\ memTomb[n] = maxCommittedTomb))

====
